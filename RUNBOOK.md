# RUNBOOK

Core-owned quantity planning and the 2-hour regular-session refresh are described
in [CORE_QUANTITY_SIZING.md](docs/CORE_QUANTITY_SIZING.md). Deploy compatible Exec
intake/revision handling first. Inspect existing plan submission sizing evidence
and Exec v4 `core_quantity_state` readback; never rerun the daily pipeline or
deciders merely to refresh quantity, and never use quantity refresh to change
accepted price levels or sell filled holdings.

Accepted dispatches retain their bounded request and response acceptance proof
after activation, including when quantity/readback data needs compaction. Normal
readback may recover `unproven_remote_acceptance` only from the exact complete
remote batch ACK, matching destination, original material and unchanged source
revision. Current-session conditional watches also need valid original price
geometry and no blocking reasons before eligibility is restored. Other manual
review reasons stay fenced. After successful proof recovery, the normal Core
quantity refresh renews expired policies and validates Exec's revision ACK;
do not replay an expired policy or rerun daily agents to repair this state.
Canonical proof binding alone does not restore eligibility; a complete
follow-up order, execution and scoped-position readback must admit the watch.
An exact legacy watch rejection carrying Exec's persisted transient Core
authority evidence remains a quantity-renewal candidate. Repeated readback must
retain that diagnostic truth and accept the exact pending/active state only
after normal rearming; generic and permanent rejections remain fenced.
Verified historical pre-broker rejections stay in order history/counts, while
the overview and daily board classify the proven recovered current watch.

For an already active, accepted KRX watch, a superseded Core observation,
stop-price, account or liquidity check can leave a rejected attempt in Exec order history. Core
requires matching plan, item, current quantity and no-exposure evidence plus
an explicit pre-dispatch safety fence before separating such history from
current board status. This readback never reopens a terminal plan or retries
an order. Inspect the original failure in order history. A broker ID,
submission timestamp, uncertain submission or incomplete evidence prevents
this classification.

A confirmed KIS buy rejection stays in order history. Only within that same KST trading date may Core reflect an
already active Exec watch for that same item when a newer, unexpired quantity
revision was calculated after every rejection and acknowledged by Exec.
The price digest, both original source fingerprints, plan and item identities,
remaining allowance, and all four readbacks must agree with zero exposure.
Only the matching rejection projection and an appended live-watch warning can
be reversed, subject to reproducing the full accepted fingerprint. Inspect
`historical_broker_rejection_count` and `current_order_status_counts` alongside
the complete order counts. The order summary has no dedicated rejection time.
Even the last broker sync must predate the new revision. A later sync can
therefore keep recovery blocked. A rolled-back `quantity_scope_busy` update
does not replace an existing ACK. Readback may confirm that retained revision
only when calculation and ACK times match, no request is pending and Exec
independently proves the exact live allowance. The failed update stays recorded.
This reconciliation never replays orders, changes sizing or relaxes market checks.

Market setup evidence now follows the input block order across restarts.
When rebuilding the same snapshot, Core retains the existing ordering only
for equivalent setup lists and their matching final-judgment prefixes. Changes
to evidence still change the plan fingerprint.

When Core quantity sizing is enabled, an account BUY fence still permits Core
to prepare an initial quantity policy for monitor-only WAIT/watch candidates.
The policy may validly have zero quantity; the fence and execution-time checks
still control orders. Missing Core quantity evidence blocks that candidate's
handoff instead of silently selecting `exec_agent_sized`. An already accepted
legacy sizing contract cannot be converted through the quantity-revision API;
retire it through the official revocation/ACK path before issuing a new plan.
Historical write-ahead reconstruction preserves its original quantity policy
so enabling Core sizing does not prevent exact remote acceptance reconciliation.

The portfolio-budget rollout requires Exec's fresh, complete
`core_quantity_account.portfolio_risk` (`core_quantity_portfolio_risk_v1`) before
deploying Core. Verify its canonical account and net inventory coverage against
Core's existing complete broker positions. The effective risk fraction (at most
1.5%) is shared across account holdings, pending and conditional BUY allowances;
it is not multiplied by candidate count. Missing evidence withdraws new BUY
authority only and retries after the 300-second event debounce. Do not bypass
the evidence check or rerun agents. Fill/cancel changes and changes to another
cohort's conditional BUY allowance or risk prices trigger bounded quantity
refreshes; price ticks and own ACK timestamps do not.
Core and Exec evidence must use synchronized UTC clocks: future timestamps or
evidence older than 300 seconds are rejected rather than treated as risk-free.

Role-specific numeric entry-pattern planning and its exact final-decider-only
refresh procedure are documented in [ENTRY_PATTERN_PLANNING.md](docs/ENTRY_PATTERN_PLANNING.md).

See [weekly numeric research](docs/WEEKLY_NUMERIC_REVIEW.md) for the isolated Saturday screen and its summary-only review.

### Historical WAIT payoff check

From `apps/api`, use a timezone-aware cutoff and the existing local paper ledger.

```bash
python -B -m app.analytics.wait_payoff_replay --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger
```

This read-only check prints aggregates and leaves agents, orders and plans alone.
It compares the current six-point rule, raw score versus cost-adjusted break-even,
past outcomes by score band and a stricter match on price geometry. Each forecast
uses earlier decisions with the same role and declared horizon. Incomplete
publication at decision time makes a band unavailable. Historical scores precede
the new target-first wording and cannot validate its effect.

Each simulation starts with KRW 10 million per role, reserves equal cash and
stop risk before touches, caps a name at 10% and shares a 1.5% initial stop-risk
budget. It marks open positions net of exit costs at each close. The declared
session limit is a research exit for signal positions. Actual signal positions
have no equivalent automatic time exit. `daily` infers touches from bars.
`observed` requires a dated ask and caps quantity at the original simulated fill.
It prefers a sufficient later same-day bid, then uses the close for ambiguous
entry-day extremes and stop-first daily bars for later sessions. `without_ask`
counts otherwise funded plans without qualifying ask evidence. This can include
missing observations. `displayed` permits full displayed depth, `mature` limits
entry cohorts to elapsed horizons, `adverse` gives ambiguous stops priority and
`stress` adds 50 bps per side. No scenario asserts actual fills.

To isolate entry evidence, quantities and price levels on the same roll-forward
shortlist, run this separate read-only diagnostic from `apps/api`.

```bash
python -B -m app.analytics.wait_price_paths --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --recent-from 2026-12-14
```

`strict_ids` uses the original ledger ID. `verified_revisions` also admits a
unique pre-open copy of identical feedback and price terms. Its stages first
restrict daily touches to documented asks, then change price, add ask-only
entries, cap sizes and apply timed exits. `resized_bids` checks the first
sufficient recorded bid for the funded quantity. The ledger is sampled, checks
quotes against the daily range and stops tracking at the original exit.

`variants` holds the positive historical band shortlist fixed and tests only
its first documented entry per decision. `all_wait_control` removes that shortlist
filter. The 1.8 reward/risk screen assumes a 50 bp budget plus a spread of
zero to two ticks. This is a gate only. The P&L applies paper costs once.
`without_qualifying_ask` includes rule rejections and missing evidence.
`also_passes_at_trigger` keeps reservations fixed and requires the same net
ratio at both the planned trigger and the recorded ask. The recent window is
a sensitivity check on the same history.

### Core WAIT pricing in paper mode

Deciders still provide structural trigger and chase bounds, a target, a hard
stop and its invalidation rationale. Core prices a separate paper entry. For
a signal pullback the risk reference is the lower of the hard stop and the
trigger minus one ATR14 rounded down to the KRX grid. For a short breakout
the hard stop is the reference and the default chase allowance is zero ticks.
The executable ceiling is the lower of the structural limit and
`(target + 1.8 * risk_reference) / (2.8 * (1 + cost_fraction))`, rounded
down to a stock tick. Cost includes the current paired spread at evaluation.
The pre-open reservation assumes zero spread. Quantity also respects the
cash and loss budgets with a minimum risk distance of one ATR for signals
and half an ATR for shorts. The actual stop never moves.

For hydrated watches with a verified source ATR, cost and positive paper size,
the observer checks each paired book until the first eligible ask or a bid at
or below the stop. It uses displayed size and the frozen paper quantity as
caps. It accepts exchange-dated books during continuous trading with at most
three seconds of delay. The first terminal observation is queued to
`price-observations/<session>/pricing/<snapshot>.json`. It grants no authority,
does not change score eligibility and does not request additional broker data.

Run the independent comparison from `apps/api` with local data paths.

```bash
python -B -m app.analytics.wait_pricing_replay --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --recent-from 2026-12-14 \
  --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --tape /path/to/krx-research/tape
```

Both price policies use the same normalized paper account and historical
candidate set. The one- and two-tick cases use the first verified ask, including
independently verified asks after a trade-only record. `paired` replays available
two-sided books in receipt order and limits fills by displayed size. It can
retry after an unaffordable spread. `paired_first` stops at the first in-band
book. Neither run reconstructs real account approvals or guarantees execution.
Open positions are marked net at the last close. A missing tape means no
paired evidence. The strategy comparisons are exploratory and share history.

Run the read-only WAIT first-hit model from the same directory. The command
uses the local ledger and tape, prints JSON and cannot submit or change orders.

```bash
python -B -m app.analytics.wait_first_hit_replay --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --tape /path/to/krx-research/tape
```

Each role and holding period needs at least 30 resolved asks over eight
entry dates. Only complete windows with all bars available by the prediction
cutoff enter the fit. The three outcomes are target first, stop first and
expiry. The label uses one sellable share. The account checks funded size.
After the entry session use daily bars, resolving opening gaps before
ambiguous intraday crossings. The latter count as stops. The conditional
net estimate includes observed stop overruns, expiry returns and paper costs.

Compare `supported` with `positive` for sessions with a trained model.
Compare `baseline` with `fallback` for the entire history, retaining the
existing rule where training was insufficient. The paired replay retests
the net estimate at each eligible ask. Selection diagnostics use first
asks with a one-tick spread assumption, before account limits. Upcoming
forecasts assume entry at the trigger and convey no buy authorization.

Use the same ledger, cutoff and tape for the independent target and sizing
sensitivity check. This command only reads local data and prints JSON.

```bash
python -B -m app.analytics.wait_reach_replay --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --tape /path/to/krx-research/tape
```

* `band` preserves the prior shortlist. `all_wait` checks sensitivity to
  selection. Both use independent paper balances per role. Neither checks
  live authorization. The one-tick trigger check assumes the existing spread
  and cost hurdle. The account charges actual modeled costs once.
* `pressure_required` needs positive net buying over the last minute plus
  faster turnover or improving relative bid depth. Counters use completed
  receipt seconds near the start, midpoint and end of two minutes. Missing
  or inconsistent evidence stays unknown. `pressure_if_known` admits unknowns.
* For each stock, compare the proposed move with nonoverlapping windows
  of the same holding length in the preceding 252 sessions. Use only bars
  published by the decision, with prior ATR14 relative to price between
  two thirds and 1.5 times the decision ratio. Open-to-high excursions
  ignore the entry condition and stop. They measure potential range, not
  a probability of a profitable fill. Require 12 windows for a historical
  cap or rare flag. Never infer a recovery within the same bar as a stop.
* `q50` and `q75` cap the target at the corresponding historical move
  where compatible with the chase limit. Exit-only runs preserve entry
  rules. Repriced runs recheck the 1.8 net reward/risk hurdle. Original
  ledger bids can miss crossings of a revised target between observations.
  The paired tape replays entry-day depth. Later days use daily bars.
* `within_atr` tests the first eligible ask only. `plan_atr` uses the
  frozen trigger. Widths of 0.8 and 1.2 test sensitivity. Early and late
  accounts start flat. Issuer omissions keep the same pre-open budgets.
* `probability_size` halves the risk-limited quantity at nonpositive net
  expectancy. `half_control` halves every modeled reservation. Both preserve
  unmodeled decisions and respect displayed size. `combined` uses the range
  filter and probability sizing, adding flow only where tape is available.

Run the isolated short breakout study from `apps/api` with the same
ledger and tape paths. It reads archived inputs without invoking agents.

```bash
python -B -m app.analytics.short_breakout --as-of 2026-12-28T04:00:00+09:00 \
  --lookback-days 180 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --tape /path/to/krx-research/tape
```

Three-session breakout estimates match target and stop distances in
ATR units. They exclude incomplete prior sessions, require five entered
dates and shrink toward zero gross return with ten neutral dates. The
replay accepts fresh stream quotes and timed REST confirmations, including
exact bid and ask matches across prior ledgers. A second book after one
to five seconds must still support the trigger without a higher ask. A
third tests delay. A halt, stale or incomplete book interrupts confirmation.
Sessions with matched ledger quotes but no recording file are compared
separately under `ledger_only`. No fill is assumed between quotes. Compare
`fixed_reservation_pct` with `return_pct` to isolate concentration from
eligibility. The former reserves for every original WAIT. The latter
allocates across the selected shortlist. Inspect open positions, missing
books and adverse daily-bar ambiguity before interpreting a difference.

Run the independent stop and entry replay with the same inputs. This
read-only comparison does not update agent decisions or live plans.

```bash
python -B -m app.analytics.wait_stop_replay --as-of 2026-12-27T14:00:00+09:00 \
  --lookback-days 48 --ledger var/decider-evaluation-refresh/watch-audit/paper-ledger \
  --tape /path/to/krx-research/tape
```

* For complete three-session short and five-session signal windows,
  `reached` needs a high at or above target on a day strictly after a stop.
  `below` ends below the original stop without such a recovery. Its
  `persistent_subset` never trades back to entry on subsequent days and
  closes below the stop each day. Do not add this subset to the total.
  `other` and `last` separate the remaining paths and final-day stops.
  The one-share path diagnostic is independent of funding. Stored bids
  can end at the old stop. Inspect adverse entry-day ambiguity as well.
* `band` uses the prior shortlist and `all_wait` includes all horizons.
  With first asks, 5 and 15 skip initial observations during the specified
  opening minutes. With paired books, later offers can qualify. Short
  confirmation waits at least three seconds for an equally good or better
  book. Signal confirmation requires a dip then a fresh one-tick rebound
  at or below the initial ask. Original stops always invalidate pending
  entries. The delay check requires a new qualifying offer no worse than
  the signal price, at least one second later and within five seconds.
* `wide` isolates exit changes at the original entry threshold. It tests
  minimum distances of 0.5 and 0.75 ATR14 respectively. `strict` requires
  the full width and net reward/risk of 1.8. `bounded` limits widening
  to preserve that hurdle. Stops never tighten and targets stay fixed.
  The risk comparison uses the original quantity affordable at the same
  quote after depth, including both sides of costs. Round down, skip zero
  and retain the 1.5% portfolio loss budget. Gaps can exceed planned loss.
  `size_only` keeps original exits using the revised sizing rule.
  `paired_depth_cap` also limits later offers to initial displayed size.

## Goal
Run `kai-trading-core` as a 24/7 local service.

## API service
Working directory:
- `apps/api`

Start command:
- `./start-api.sh`

What it does:
- loads `apps/api/.env` before interpreting launcher controls, while preserving explicit process-environment overrides
- chooses `PYTHON_BIN` when explicitly set, otherwise the active virtual environment, `apps/api/.venv/bin/python`, or `python3.11` on `PATH`, in that order
- installs Python requirements when `INSTALL_REQUIREMENTS_ON_START=true`, or in the default `auto` mode only when required imports are missing
- when `DB_AUTO_UPGRADE=true`, runs deploy preflight before uvicorn, applies `alembic upgrade head` itself when the database is safely behind head, then verifies `--require-head` before starting the server
- starts FastAPI via uvicorn on `127.0.0.1:8000` by default
- if `UPSTREAM_BEARER_TOKEN` is set, all incoming API requests require `Authorization: Bearer <token>`
- local orchestration should prefer `python3.11 -m app.internal.ops ...` over raw localhost `curl` so bearer auth does not break internal jobs
- when `./start-api.sh` handles the migration path, it exports `DB_AUTO_UPGRADE=false` for the uvicorn process so FastAPI lifespan startup does not immediately run a duplicate migration pass
- if `API_REQUEST_LOGGING_ENABLED=true` and/or `UPSTREAM_HTTP_LOGGING_ENABLED=true`, the service writes rotating JSONL audit logs under `apps/api/var/log` by default

## Migrating the former Observatory equity history

Core now owns daily equity history. To cut over an installation with an existing Observatory history, use a maintenance window outside live dispatch. Stop the old `com.kiseyno.observatory-equity` collector and leave its private SQLite file in place. From Core's `apps/api`, run:

```sh
.venv/bin/python -m scripts.import_observatory_equity "$HOME/.local/state/openclaw-observatory/equity.sqlite"
```

The importer verifies existing amounts and refuses a conflicting date instead of overwriting it. It imports only daily totals and dates. Restart Core, confirm the private history route, then switch Observatory to the Core API and verify its public response omits every amount. Keep the old SQLite file as a private backup until the cutover is confirmed.

## US index snapshot rollback

Before downgrading migration `20261124_0091`, export and retain `us_index_input_snapshots`; downgrade drops that table and its immutable capture history.
After writing history snapshot schema `2`, retain compatible readers; never rewrite or delete immutable captures to downgrade. See [history rollback](docs/US_INDEX_HISTORY.md#rollback).

## Manual US index input collection

After migration `20261124_0091` is applied, run `python -m app.internal.us_index_collect`
from `apps/api` with Core's database and KIS credentials. This makes one sequential
real-domain quote request per index (`SPX,COMP,SOX`) and saves each valid capture
independently. To retry only a failed index, pass `--indices COMP --as-of <original-aware-timestamp>`.
JSON output distinguishes normal missing prices (`unavailable`, exit 0) from
technical failures (`failed`, batch exit 1); invalid arguments exit 2. The command
does not run migrations, daily stages or orders and is not scheduled. See the
[collector contract](docs/KIS_API_ONBOARDING.md#manual-us-index-collector-fifth-integration-slice).

## Independent preopen US-index schedule

The optional standalone `python -m app.internal.us_index_preopen` command owns
07:00/07:05/07:10 KST collection slots and stops new requests at 07:12. It retries
only unavailable/failed indices, preserves committed captures after interruption
and never starts or blocks daily stages, monitoring or orders. Keep one persistent
`var/us-index-preopen` directory; do not reset today's spent-attempt checkpoint.
After complete collection, the CLI attempts to freeze the exact three committed
inputs before 07:12 KST. Treat `input_freeze.snapshot_ids` and its `manifest_id` as
the frozen identity; top-level `snapshot_ids` remain collection evidence and may
differ. Retain `frozen/<real|mock>-YYYY-MM-DD/{input.json,seal.json}` with the linked
snapshot database. Never delete an unsealed candidate to select different IDs.
The job account needs directory-fsync support and permission to open the state
path's ancestors through its filesystem mount root; a sync error cannot seal input.
See the [freeze and replay contract](docs/US_INDEX_INPUT_FREEZE.md) for reading
sealed inputs after the window and handling interrupted or corrupt evidence.

After deploying a reviewed remote revision with migration `20261124_0091` applied,
preview `bash scripts/install_us_index_preopen_launchd.sh --print`, then install
without `--print`. This registers a separate, opt-in per-user polling job; nothing
is installed automatically by Core startup. See [full recovery and deployment
instructions](docs/US_INDEX_PREOPEN_COLLECTION.md). A sleeping Mac can miss the
window; an unsealed candidate cannot be promoted after 07:12. A valid seal is
input evidence only; strategy validation and activation remain separate work.

## Read-only US-index features

From `apps/api`, run `python -m app.internal.us_index_features --target-trade-date 2026-11-25 --state-dir var/us-index-preopen` to calculate descriptive metrics from that date's verified seal. Supply optional `--history-date` arguments oldest first, at most 20; no history is discovered automatically. Missing current or explicitly requested history seals are normal unavailable results (exit 0); technical failures exit 1 with a safe `error_type`, and malformed arguments exit 2.

Two-close inputs provide returns and spreads; acceleration needs three closes and the 20-return lagged baseline needs 22. Missing sessions stop the baseline, including gaps caused by KRX closure or special-hours collection no-ops. Preserve unavailable values; never backdate seals or manufacture zero returns. The command does not collect, schedule evaluation or publish signals. See [feature formulas, output and limits](docs/US_INDEX_FEATURES.md); the separate observation runner below owns optional 07:15 evaluation.

For opt-in full history, add `--include-history` to the manual or preopen collection command and to the read-only feature command. The modes share preopen claims and the nine-fetch budget; preserve the same state directory. History freezes use `frozen-history/`, leaving existing seals unchanged. The feature flag reads that namespace and cannot combine with `--history-date`. See [explicit commands, cutoff and rollback](docs/US_INDEX_HISTORY.md).

## Independent US-rebound observations

US rebound is disabled by default. Deploy a reviewed remote revision and apply
additive snapshot migration `20261124_0091` before registering the new job. Set
`US_REBOUND_MODE=observe`, explicit `US_REBOUND_ENABLED_FROM=2026-11-27` and a
persistent `US_REBOUND_STATE_DIR` in `apps/api/.env`. Preview with
`bash scripts/install_us_rebound_launchd.sh --print`; install without `--print`.
The independent job polls 06:45–15:30 KST, collects full history in the existing
07:00/07:05/07:10 slots before 07:12, and evaluates from 07:15 until before 08:40.
It enables the new job, then persistently disables the optional legacy preopen
job only after successful registration, preserving its plist and all state.

`GET /strategies/us-rebound/status?target_trade_date=2026-11-27` reads evidence
without provider/order calls; normal calendar gaps are `NO_SIGNAL` and missing
input expires as `UNAVAILABLE`. This is observation only: no paper/live order
connection, calibrated thresholds or execution authority in `observe` mode. The
separate rule handoff remains disabled by default and paper-only; explicit paper mode,
approved private policy and independent execution opt-in are required. Its ETF/
account evidence is limited to durable 08:20/08:30 attempts, with no provider
refetch for minute polling or uncertain RPC recovery. It does not block the
existing agents or daily pipeline. See [configuration, Thanksgiving calendar,
evidence recovery and rollback](docs/US_REBOUND_OPERATION.md); preserve baseline
Core/Exec/daily services and all checkpoints, seals and evaluations.

## Health checks

Weekly observed WAIT learning runs in its own hourly Core worker when
`MONITOR_LEARNING_ENABLED=true`, with Saturday 09:00 KST admission and weekday
catch-up. Inspect `GET /agent-context/monitor-learning` without refreshing or
rerunning agents. For stored-only manual catch-up, load the service environment
and run `python -m app.analytics.monitor_learning` from `apps/api`. See
[operation, evidence limits and the web handoff](docs/MONITOR_LEARNING.md).

- `GET /health`
- `GET /broker/kis/health`
- `GET /quotes/realtime/monitored`
- `GET /market-data/crypto/markets`
- `GET /market-data/crypto/tickers?markets=KRW-BTC,KRW-ETH`
- `GET /market-data/crypto/candles?market=KRW-BTC&interval=day&count=30`
- `GET /market-data/crypto/candles?market=KRW-BTC&interval=minute&unit=15&count=30`
- `GET /market-data/crypto/strategy-context?markets=KRW-BTC,KRW-ETH&count=30`
- `POST /broker/kis/intraday-snapshots/collect?symbols=005930`
- `GET /broker/kis/intraday-snapshots?symbols=005930&limit=5`
- `GET /portfolio/summary`
- `GET /portfolio/equity-history` (private)
- `GET /trading/orders/exec/runtime?refresh=true`
- `GET /trading/orders/exec/signal-decider?target_trade_date=2026-04-30&refresh=true`
- `GET /trading/orders/intraday-auto-sell?account_reference=KIS:12345678-01&symbol=005930&refresh=true`
- `POST /trading/orders/intraday-auto-sell/run-if-due`
- `GET /macro/ecos/series?stat_code=722Y001&cycle=M&start_period=202401&end_period=202403&item_code_1=0101000`
- `GET /macro/context`
- `POST /macro/context/refresh?force=true`
- `GET /disclosures/dart/company-snapshot?stock_code=005930`
- `POST /disclosures/dart/sync/events?days=7`
- `GET /disclosures/dart/sync/inspect?financial_only=true`
- `GET /disclosures/dart/fundamentals?stock_code=005930&business_year=2025&report_code=11011&fs_div=CFS`
- `GET /disclosures/dart/fundamentals/history?symbols=005930&symbols=000660&start_date=2024-01-01&end_date=2024-12-31`
- `POST /disclosures/dart/fundamentals/capture?limit=20`
- `GET /disclosures/dart/fundamentals/capture/inspect?capture_status=failed`
- `POST /disclosures/dart/fundamentals/backfill/current-universe?symbol_limit=25&capture_limit=250`
- `POST /disclosures/dart/fundamentals/daily/run-if-due?market_date=2026-04-14&symbol_limit=250&capture_limit=500`
- `GET /disclosures/dart/fundamentals/daily/inspect?market_date=2026-04-14`
- `GET /disclosures/dart/filings/document?rcept_no=20260407000001`
- `GET /disclosures/dart/filings/xbrl?rcept_no=20260407000001&report_code=11011`
- `GET /fx/koreaexim/rates?search_date=20260406&currency=USD`
- `GET /scanner/trending-stocks?period=5d&direction=both&limit=20`
- `GET /eod/status`
- `GET /agent-context/feedback/decider-coverage?market_date=2026-05-08`
- `POST /agent-context/signal-decider/weekly-learning/publish`
- `GET /agent-context/signal-decider/weekly-learning/latest?as_of_date=2026-10-13`
- `POST /agent-context/feedback/rebind/prepare`
- `GET /eod/pipeline/status`
- `GET /eod/pipeline/stages`
- `POST /eod/master/refresh-if-due`
- `POST /eod/pykrx/universe/refresh`
- `POST /eod/pykrx/backfill`
- `POST /eod/pykrx/daily/run-if-due`
- `POST /eod/pykrx/enrichment/collect`
- `GET /eod/pykrx/enrichment`
- `POST /eod/pipeline/run`
- `POST /eod/technical-snapshots/compute`
- `GET /eod/technical-snapshots`
- `POST /eod/action-summaries/compute`
- `GET /eod/action-summaries`
- `POST /eod/signal-features/collect`
- `GET /eod/signal-features`
- `POST /eod/market-risk-snapshots/collect`
- `GET /eod/market-risk-snapshots`
- `POST /eod/market-risk-filters/compute`
- `GET /eod/market-risk-filters`
- `POST /eod/low-risk-factors/compute`
- `GET /eod/low-risk-factors`
- `POST /eod/beta-factors/compute`
- `GET /eod/beta-factors`
- `POST /eod/advanced-value-factors/compute`
- `GET /eod/advanced-value-factors`
- `POST /eod/unified-value-factors/compute`
- `GET /eod/unified-value-factors`
- `POST /eod/momentum-factors/compute`
- `GET /eod/momentum-factors`
- `POST /eod/composite-factors/compute`
- `GET /eod/composite-factors`

## Isolated Codex agent evaluations

Run `scripts/kai-agent list` to inspect the seven roles. Preview a completed
KRX cohort with `scripts/kai-agent run technical-summarizer --date YYYY-MM-DD --all --dry-run`.
See [CLI usage and evidence requirements](docs/CODEX_AGENT_CLI.md) for private
comparisons, role memories, advisory reports and retry behavior. This independent
command has no daily-stage or trading authority.

## Daily KRX agents with Codex

Install the reviewed Core tree with its runtime contracts. Verify the service
user has a working Codex CLI and file-backed login. Both daily flags default to
false. For the full rollout, set `KRX_DAILY_CODEX_ENABLED=true`, keep
`OPENCLAW_FEEDBACK_TRIGGER_AFTER_FUNDAMENTALS_REFRESH=true` and restart Core
while idle. The latter still enables the feedback stage.

With the full flag enabled, explicit KRX symbol and market feedback, DART
follow-ups, retries and the scheduled pipeline use the same Codex runtime.
Codex reads the tracked role profiles and nine versioned contracts from
`runtime_contracts/codex` in the release. Keep the complete tree, including
`v1`. No gateway token, workspace sync or OpenClaw service is needed.
Deploy the matching weekly analysis runner with Core while both are idle.
The scheduled market, news and daily review processes read
the same environment on their next run.

Use `KRX_CODEX_DECIDER_BINARY` to select a compatible absolute executable if
the default CLI cannot use the configured models. This path also serves the
technical and fundamental summaries, supplementary analysts and CLI reviews.
Verify completed-session evidence with the [role settings](docs/CODEX_AGENT_CLI.md#confirming-a-publication)
before switching versions. EOD remains on the ephemeral CLI default at low
effort with a 180-second limit. Keep market close and admission gates intact.

With full Codex routing, each decider defaults to `openai/gpt-6.3-astra`.
The reviewed role profiles request `ultra` and allow up to 295 seconds inside
the existing 300 second batch budget. A smaller configured batch budget
still applies. Set `KRX_CODEX_DECIDER_PARALLEL_SUBTASKS=2` to run two symbols
at a time within each decision role without changing summary concurrency.
The two existing role-specific model environment variables override the defaults.
Change model or effort between sessions only. Historical evidence retains
its observed identity and remains separate from the new model cohort.

Verify parent `daily_codex_enabled=true`, child `agent_backend=codex_cli`,
and the [stored publication evidence](docs/CODEX_AGENT_CLI.md#daily-routing).
For rollback, turn off the full flag and restart while idle. The independent
`KRX_DAILY_TECHNICAL_CODEX_ENABLED` flag then selects technical-only routing.
Turn off both flags for the original OpenClaw routing. Recover only missing
role and symbol pairs at the original cutoff. Preserve completed work.

## OpenClaw decider identity compatibility

Core accepts the verified local agent SQLite formats 25 and 38. The database
version and `schema_meta` version must agree; file ownership, session identity,
Codex harness, completion and timestamp checks remain mandatory. Unknown
formats are rejected. A response model alias does not prove the actual provider
or model. After an OpenClaw upgrade, validate one new decider completion before
resuming its exact failed scope. Failed sessions may already have been removed
by the normal session-cleanup queue.

Scheduled agent counters preserve an explicit zero successful-feedback count;
processed failures are never substituted for successful publications.

An original scheduled decider outage can resume only from its exact verified
summary parent, financial-statement basis, cutoff and frozen role scope. A valid
retry marker with missing scope authority reports
`followup_feedback_rearm_contract_unavailable` with
`exact_parent_feedback_contract_unavailable`; it does not authorize a broader
rerun. Repair missing summaries before resuming an uncovered decider cohort.
An exact summary-parent retry retains that parent's independent prepared
decider scopes; it does not rerank candidates using the recovery-time funnel.
An authorized expired analysis replay keeps the existing order-window checks;
valid WAIT snapshots can still enter Core's observation-only monitoring during
their target session without creating order authority.

## Reviewed stale DART sync-run reconciliation

The incident-scoped reconciliation for historical sync-run IDs
`3,327,1147,1148,1149,2038` is read-only by default. It never replays a DART
request and never includes the later targeted run `5594`.

- Dry-run: `python3.11 -m app.internal.ops dart-stale-sync-run-reconcile`
- Apply: rerun with `--apply --expected-manifest-sha256 <manifest_sha256>`

Only copy the hash from a successful dry-run immediately before the reviewed
maintenance action. Apply fails closed if any target column, event foreign-key
count, running-run scope, or stale timestamp cutoff has changed. Do not apply
while DART sync, fundamentals capture, or fundamentals refresh work is active.
Dry-run uses ordinary reads and acquires no row or maintenance locks. Apply
first takes bounded PostgreSQL `SHARE ROW EXCLUSIVE` locks on the three DART
run tables and disclosure events, then repeats the complete proof and CAS
updates in the same transaction. This fences automatic writer table locks,
including a new run inserted after the initial check; a busy writer, missing
table-lock privilege, or any post-update global-running drift blocks and rolls
back the whole reconciliation.

## Current runtime expectations

### Automatic KRX recovery

A scheduled retry can repair only proven price gaps and numerical inputs
used by later calculations. These include enrichment, technical indicators,
action summaries, rankings, market risk, financial statements, factors,
signal features, macro observations and eligible numeric intraday snapshots.
Existing exact-scope, attempt, freshness and provider checks still apply.

For a price retry, compare the invocation list with the stored market membership.
Only requested symbols can be replaced in the risk snapshot, risk filter,
Piotroski and factor tables. Ranking and enrichment coverage still use the
market universe. A narrow retry only upserts the requested enrichment rows
and leaves market-wide rows untouched. The optional intraday snapshot stage
uses only eligible symbols in that request. Check risk completion against
the retry list, including any failures in that list. A skipped market-wide
category adds no symbol debt. The stored coverage of required symbol
categories still gates completion. A first run restricted by `limit` or
`symbol` cannot prove full membership and fails the risk stage before
any risk write. Only the requested symbols are marked for retry.

A missing summary, decision, news item or next-open plan never schedules a
model call or plan rebuild. Mixed failures retain the numeric scope only.
A price retry returns `numeric_recovery_only` for omitted steps. A follow-up
with only excluded work returns `numeric_recovery_no_work` without spending
an attempt or writing a successful completion. Inspect the original partial
result for outstanding feedback. Do not fill those gaps as part of recovery.

The initial daily run still owns the agent and plan stages, including a
first run admitted before the next KRX open. A scheduled catch-up after that
window only repairs data. Explicit operator stage requests remain separate.
Recovery does not establish execution readiness or change order permissions.

### Interpreting saved agent evidence

After a decision cycle loses its lease, the summary admission universe
and the set completed by all three summarizers can have different sizes.
Core resolves the named upstream run, verifies its cutoff and both sets,
and validates the admission digest against the full admitted universe.
Only previously saved decisions with matching child receipts and current
input evidence can be reused. A completed child may have been persisted
after the last parent checkpoint. For a versioned interrupted decision,
the child must have started, received that exact decision, and finished
before or at lease loss. Both recovery and planning check the same
receipt window, original summary, role assignments and input mode.
A missing receipt cannot be replaced by the snapshot creation time.
Check each role and symbol before counting the outstanding work.

`EOD_AUTO_PYKRX_EXPIRED_CURRENT_ONLY_ADMISSION_ENABLED` defaults to `false` and
requires product approval before enablement. When enabled, only the live
PREOPEN/OPEN recovery admission read may classify a closed historical model
opportunity and its exact `inquire-price-2` timeout scope outside the current
session. The original failures, retry symbols, run statuses and raw recovery
selector remain unchanged. This is a current-session admission policy, not a
historical repair or a successful-publication claim.

Classification requires the explicit current KRX target, its calendar-confirmed
previous-session automatic EOD identity, complete stored price membership and
mandatory data stages, and authoritative filter **and** snapshot rows for every
historical risk-failure symbol on that same source EOD/date. Negative risk rows
remain negative. Current source model/plan debt, current or historical price,
factor/DART failures, unknown risk, stale/mismatched source, active work and rearm
markers remain blocking. The native read `load_active_auto_eod_recovery_admission`
returns the remaining active target and separate historical classification
evidence. The scheduler includes that evidence in its existing `last_result`;
the raw selector still exposes the unchanged old debt after restart.

Risk filters bind `snapshot_captured_at` to the verified persisted snapshot
receipt, including exact-scope retries. A missing or changed receipt is real
symbol debt; a cached row from another date, EOD or source cannot replace it.
For known v1 records whose capture-reference key is literally null, the opt-in
admission read may reproduce the entire snapshot and filter payload, every risk
field and every reason using the stored raw snapshot plus dated price history.
It revalidates dormancy under the current native lookback policy as of the
explicit source date, recording the current N, complete stored-date window,
price-bar IDs/ownership/volumes, input hash and verification time. This is not a
claim about the original unrecorded N. Original payloads, capture timestamps,
statuses and errors remain unchanged. Missing or malformed references, unknown
versions/evidence, inconsistent replay, incomplete/foreign/future price inputs
and a snapshot newer than its filter remain blocking; no provider call is made.

Exhausted automatic retries are never completion evidence. Before returning
`NO_DEBT`, this opt-in read independently validates the current source's native
summary, decider and plan completion receipts, matching child run/date/cutoff/
scope, and actual plan target. It accepts a completed full daily publication or
the native reconciliation marker referencing a completed SIG/plan suffix plus a
separately published summary. The summary publisher may start while its child
is running; completion proof is required only at its finish. Old primary and
failed retry rows remain unchanged. Missing current proof keeps admission
blocked even when the raw retry selector returns nothing. An eligible current
PREOPEN retry or an uncollected prior session still follows its existing native
scheduling path; the policy never creates a retry target or resets a cap.
Completed decider identities with zero executable plans, zero WAITs, or only
blocked/low-confidence candidates remain a normal completed outcome when the
native plan proof confirms that exhaustive result; no positive plan count is required.
When entry-economics filtering proves the agent scope definitively empty, the
native three-stage skipped chain is also terminal without decider or plan
publications. Admission requires the exact no-eligible-symbol reason, empty-scope
flag, market date, linked automatic EOD lineage, and a completed zero-task
feedback child with empty summarizer role scopes and stored entry-economics
exclusion diagnostics. Scheduled input totals may retain the requested universe;
they do not represent model work. Explicit-run compacted requests must retain
their omission count. Missing, altered, active, or extra authority evidence
remains blocking; no model or plan publication is invented for an empty chain.

Recovery admission controls maintenance only. During PREOPEN and OPEN the runner
starts at most one recovery inspection in the background without awaiting it.
The inspection uses its own task key so a stalled live-session inspection cannot
occupy the CLOSED, WEEKEND or HOLIDAY daily scheduling slot.
Pending, active, blocked, failed, unknown or stalled recovery must never suppress
current-session plan refresh, Exec handoff, quantity refresh, order readback or
protective sells. Inspect recovery progress separately in `GET /eod/status`;
its completion is not evidence that a plan reached Exec. All per-plan source,
risk, price, quote, account, session, kill-switch and order-authority checks
remain required. CLOSED daily collection and explicit stage recovery continue
to use the original rules; no historical failure is erased or marked completed.

The PREOPEN planner checks the decision source separately from recovery status.
When one live daily decider cohort still blocks every source candidate, the
scheduler can return `deferred` with `source_decision_cohort_running` before
taking the source-table locks that would block the decider heartbeat. This
requires no target-day buy authority and either no plans or only unsubmitted
BUY rows blocked on that same incomplete cohort. This result carries no
completion proof and grants no authority. The next tick rechecks the source.
Existing monitoring, submissions, sells, manual requests, both post-decider
paths and OPEN refreshes keep their normal verification.

- Core server should stay up 24/7.
- The API startup path primes the persisted `/market/snapshot` cache once. On KRX trading days, an independent task owned by `background_runner.start/stop` refreshes validated KOSPI/KOSDAQ index evidence every `MARKET_SNAPSHOT_OPEN_DRIVE_REFRESH_INTERVAL_SECONDS` (default 15s) during 08:50–15:31 KST. During OPEN it immediately stages and delivers the resulting scoped Core market authority to Exec. It does not wait for master collection, plan refresh, quantity refresh, daily processing, investor flow or FX. Existing same-session completed master evidence is still required; missing proof blocks buys. The main orchestration loop retains its existing interval and work.
- Investor flow remains on `MARKET_SNAPSHOT_INVESTOR_FLOW_REFRESH_INTERVAL_SECONDS` (default 300s); FX remains on `MARKET_SNAPSHOT_REFRESH_INTERVAL_SECONDS` (default 3600s). Slow auxiliary completion merges only its own fields and cannot regress newer index observations. Shared index single-flight and durable bucket claims coalesce fast, startup and plan callers. Failed index collection preserves old source times and invalidates index authority until a valid refresh; optional FX/flow failure preserves independently valid index evidence. The 08:50 PREOPEN preparation cannot authorize BUY before same-day regular-session evidence. Source age still uses `MARKET_SNAPSHOT_OPEN_DRIVE_MAX_AGE_SECONDS` (default 360s).
- Core and Exec share a conservative REST budget per KIS app key/environment in the same token-cache directory: default aggregate spacing is 100ms in real mode and 1000ms in demo mode. This is an application safety policy, not an assertion of the provider's maximum quota. Existing per-client and ledger pacing remains. The limiter uses a separate private file from OAuth and rechecks actual admission after waits; filesystem failure prevents a provider request. See [market authority collection and delivery](docs/KRX_BUY_MARKET_AUTHORITY.md#collection-and-delivery).
- Inspect `GET /eod/status` → `background_runner.market_authority` for the independent task, last action, source time, collection/delivery durations, ACK presence and failures. This task has no 600s orchestration cooldown: transient collection/delivery errors retry on the next fast cycle, retaining existing fences and never replaying daily agents. No new authority is published from an unfinished collection. An unavailable/failed refresh cannot overwrite later successful index evidence. No fixed-delay recovery condition is added.
- Open/trend evidence uses the KIS intraday index-bar business date and session time as its observation timestamp; the time-series request includes prior-session rows so PREOPEN can retain the latest provider proof, while cache collection/attempt timestamps never relabel or order a prior-session row. A newly built snapshot without provider `as_of` is not persisted or served: Core preserves a valid last-good snapshot as stale, or returns controlled unavailability until the next immediately-due refresh repairs an empty/legacy null cache. The same KIS index response's `prdy_tr_pbmn` is the preferred prior-session turnover baseline. PyKRX is queried only when that field is unavailable, and only a `completed`, zero-failure EOD run with complete as-of-universe metadata, exact requested-versus-persisted symbol membership, and matching SHA-256 membership digests qualifies. A missing or timed-out fallback leaves the fresh index leg visible but disables value-expansion confirmation.
- If only one market loses its current price or timed bar, the snapshot reports partial coverage. Inspect each market's `index_leg` and `freshness.last_refresh_error`. Only the market with independently verified current proof can pass. An unavailable market keeps an internal timestamp strictly for rejecting out-of-order data. It supplies no current price or buy authority. Two missing markets still fail closed.
- Each live index refresh starts with current-before, one-minute-series, and current-after KIS reads per market. The timestamped bar must fit the monotonic cumulative-turnover bracket, and the newer current response becomes the displayed row. Only a well-formed, fresh, same-session mismatch with nondecreasing current turnover gets one recheck after a 0.2s asynchronous backoff, reusing the prior current-after as the new current-before. This adds at most two paced GETs through the same KIS client: one time-series read and one current-index read. Budget the usual two current-index plus one time-series request, with a maximum of three current-index plus two time-series requests per market per refresh. The strict comparator, provider timestamp validation, freshness limits, and session checks remain unchanged; an unsafe or unsuccessful recheck stays fail-closed.
- A delegated v4 create is preceded by a durable, compact `pending_remote_ack` record. Restart recovery and all later readback/revocation calls must match its normalized original Exec URL, runtime mode, dispatch source, and account reference. If those settings change, Core sends nothing to the replacement endpoint and leaves the authority in manual review; restore the original destination or reconcile it explicitly. Bearer-token rotation at the same destination is supported, and tokens or embedded URL credentials must never be stored in dispatch evidence. Pending remote ACK state remains managed after dispatch or next-open execution is disabled: Core performs same-destination readback and revocation before routing can fall back to Core-local buys.
- Deploy Exec before Core. Verify that the receiver supports `observed_only_per_market_v1` before rolling out market-specific decisions. An older receiver may reject the request or omit `allowed_markets`. Both outcomes prevent new entries under this policy.
- Core commits a `current_live_market_buy_authority_v1` observation and outbox row for the exact KIS/KRX/KRW runtime and account before OPEN v4 buy dispatch. It posts to Exec at `POST /runtime/core-buy-authority/observations` even with no candidates. KOSPI and KOSDAQ each require their own current evidence. Missing or stale evidence blocks the affected market. Delivery failure or a mismatched ACK prevents dispatch.
- A `monitor_candidate` / `intraday_watch_buy` plan from either decider may still be delivered to Exec while the scoped buy-authority fence is active. Exec continues price and trigger monitoring and must keep order submission blocked until it observes a fresh `allow`.
- Following an acknowledged `exec_contract_quarantined` revocation, a fresh, authoritative same-session risk-off observation newer than the quarantine permits a new watch generation only for a matching, bounded Signal WAIT or short-term trigger watch. The original decision, policy, account, contract and exposure checks still apply. Missing market proof keeps recovery closed. Immediate buys still require an explicit market allow.
- Open-session buy authority is evaluated from the exact KOSPI/KOSDAQ provider leg used by the candidate. A failed or stale unrelated snapshot leg such as USD/KRW does not invalidate a fresh, provider-sourced, same-session market breadth proof; the market-specific freshness, provenance, universe-coverage, and bucket-consistency checks still fail closed independently.
- Ordinary live KRX BUY breadth authority remains evaluable throughout the 09:00–15:30 KST regular session, including after 14:30. The 14:30 cutoff belongs to specialized open/trend sizing and shadow context, not to the route-wide market-evidence fence. Fresh severe breadth still rejects new BUY authority; missing, stale, cross-session or unproven evidence still blocks it. Strategy sizing windows and each plan's own entry expiry remain independently enforced.
- Match the latest observation identity, fingerprint and scope. Require `projection_pending=false` and an explicit entry for the listing in `allowed_markets` consistent with the observed market decision. A mixed decision keeps `fence_active=true`. A fresh advancing allow releases only that market once projected. A newer cached sample for that listing requires fresh authority. Account drawdown, kill switch, order expiry, quote, quantity and broker checks remain independent. See [the unified market policy](docs/KRX_BUY_MARKET_AUTHORITY.md).
- The accepted contract proof stores the exact ACK mapping from each Core item key to its Exec plan ID and plan-item ID. Exec v4 `item_acks` are immutable acceptance proof; operators and code must use `item_states`/Core `current_state` for live status. Plan-wide `contract_quarantined` overrides the historical accepted ACK, terminal no-execution outcomes make the Core row non-active, and unknown statuses remain unknown. Readback status is merged only on an exact three-field match. When remote orders or executions provide stable IDs, every supplied item/order ID plus symbol and side must resolve to the same ACK-bound item; symbol fallback is allowed only when no stable ID exists. Plan-scoped position reads require both external and internal plan IDs, KIS/KRX route proof, and one non-empty opaque account scope. Conflicts are discarded with a contract error and any later revoke continues to use the original ACK IDs. Compact readback total counts are not item counts: incomplete order/execution sources are excluded from P/L unless a complete alternate source exists.
- Exec US-account evidence is intentionally fail-closed. Each non-zero holding needs a finite, non-negative broker market value or a deterministic average-price/quantity/unrealized-P&L derivation, and each open buy needs a known positive-price notional. Legacy cumulative fills without explicit `fill_time_precision` are treated as `observed_upper_bound`, make FIFO chronology indeterminate, and block US new buys until a later exact-scope verified-flat boundary. Duplicate fill IDs deduplicate only when quantity, base/quote notional, price, settlement currency, transaction cost, coverage, source, and currency-conflict evidence agree; an economic conflict excludes the entire group from realized P/L and blocks US new buys for review.
- The shared KIS OAuth issuance lease is a hard monotonic deadline for Exec async and sync lock waiters, including the sync coroutine bridge. Lock or cache-operation timeout is retryable (`503`, `TRANSIENT`, `RETRY_PENDING`): confirm contention or lease expiry and retry normally. Do not bypass the shared cache, issue an uncoordinated token, or replay the failed broker request.
- A transient critical-evidence revocation can produce a new dispatch generation only after the exact revocation ACK, unchanged authority/destination/material fingerprint, and a fresh authoritative allow observation. Explicit revocations, route or material changes, and manual-review rows never auto-resume.
- If an `exec_contract_quarantined` revocation entered manual review only because its persisted v4 proof was invalid, an operator may reconcile the original immutable contract after independently proving no orders or exposure. Resend the exact last stored revocation request to the original Exec destination, then pass its fully validated all-items-`revoked` response to `apply_exec_revocation_ack`. Core accepts this late ACK only for an unchanged original WAIT/watch row, snapshot and authority fingerprint, with the original accepted item/destination bindings and persisted BUY quarantine proof. The supplied request must exactly equal the canonical request reconstructed from the frozen staged revocation. Manual-review history may already have been omitted by the existing payload budget; any retained prior request/response must still match the original proof failure, and Core never invents a lost response. The new terminal ACK is appended and retained as critical evidence, any surviving failure history is preserved, and the row remains `revoked`/`blocked`. It never resets the row to active or retries generic manual review. A new generation still needs the existing fresh-market, policy, agent and destination checks; do not rerun completed deciders or clear execution fences.
- For that acknowledged quarantine only, a complete, exposure-free terminal readback captures `exec_terminal_authority_preimage_v1` before changing its seven owned validation/trace telemetry paths. Repeated reads retain the first identity-bound witness through temporary clock or material drift; the planner independently requires valid time and reversal of exactly those paths to reproduce the complete frozen revoked-row fingerprint. Legacy rows without a witness stay closed; a separately reviewed reconciliation may supply the exact before-values from the canonical Core ACK artifact, marked `source=canonical_core_ack`, only after the same complete hash check. The normal current-session planner may then retire the old accepted contract even if optional revision history was budgeted away, provided the exact full terminal ACK, original accepted material/item/destination proof, unchanged WAIT/watch source, policy and agent, and fresh same-day market evidence after quarantine all validate. The newly created retirement audit is explicitly marked `reconstructed_at`/`evidence_basis` with frozen fingerprints; it does not claim a historical archive timestamp. Its provenance and retirement reason survive history compaction when that optional record is retained. The replacement keeps the original decision snapshot and prices and receives a new plan ID; contract identity remains `(plan_id, core_item_key)`.
- Live Exec dispatch requires exactly one explicit valid `SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS` KIS account and exact handoff-row binding to it. Missing, invalid, multiple, mismatched, or synthetic `KIS:00000000-00` routes fail before HTTP; the synthetic route is limited to mock/paper dispatch and monitor-only planning.
- Core and Exec check KOSPI and KOSDAQ independently. Live breadth uses `risk_count_basis=observed_only`. The denominator is advances + unchanged + declines. Upper and lower limits are subsets of those directions. The completed same-session KIS master provides an upper bound for coverage. Counts matching the master are `verified`, valid partial counts are `bounded`, and missing or inconsistent evidence stays `unverified`. Inspect `raw_buckets`, `observed_symbol_count`, `unobserved_symbol_count` and `coverage_ratio` before diagnosing a threshold crossing. A gap contributes to coverage alone. Both services validate provider dates, bucket totals, subset semantics, coverage and master proof before evaluating existing thresholds.
- On upgrade, Core can recompute current breadth from validated raw cache rows. The optional intraday trend starts a fresh window because prior ratios used a different denominator. It needs three distinct observations spanning ten minutes. Ordinary breadth evaluation uses current evidence immediately.
- `aggressive_open` and `trend_day` remain observable shadow regimes, but their uncalibrated 2.0x/1.25x sizing and confidence uplifts are shadow-only: live `quantity_multiplier` is capped at 1.0 and live entry-priority boost is disabled. The value-expansion audit records the actual elapsed fraction and conservative denominator (`max(actual, 0.25)`); no full-day linear extrapolation or last-known fallback is used.
- `GET /market/snapshot` serves the persisted snapshot read model instead of making live upstream calls per dashboard request.
- Core owns one KIS realtime domestic price websocket for currently monitored execution-runtime symbols when `KIS_REALTIME_PRICE_ENABLED=true`; dashboard reads use process-local memory through `/quotes/realtime/monitored`, `/quotes/realtime/monitored/stream`, and execution-runtime display price fields instead of browser-side KIS sockets or request-time KIS quote fan-out. When monitored symbols exceed websocket capacity, execution-runtime dashboard rows can display local quote-cache/current-quote/daily-close fallbacks with explicit `price_source`, `price_status`, `display_price_available`, and realtime subscription metadata. Subscription-source refresh is time-bounded and preserves the last observed symbols on timeout, so a slow read-model build cannot hold the websocket forever in `starting`.
- The market-risk filter also blocks a symbol with `no_recent_trading` when it has a stored zero-volume bar for each of the last `MARKET_RISK_DORMANT_LOOKBACK_TRADING_DAYS` market sessions (default 10), independent of KIS's explicit halt flag. Halted, long-suspended, and wind-down symbols keep receiving bars with zero volume, so they stay in storage and collection but drop out of the candidate universe, agent eligibility, and the deciders, and the exclusion clears by itself on the first session with volume. A symbol with a missing bar inside the window or with fewer than N sessions of history is never excluded. If the dormancy lookup itself fails, the stage logs an error and continues without it rather than failing screening. On 2026-11-06 this window found 103 dormant symbols, 97 already failing on the halt flag and 6 (not traded for 8 to 32 months) that were still passing.
- WAIT recheck/reassessment is retired. A valid WAIT from either decision lane must already contain positive trigger, chase, target, and stop prices ordered as `stop < trigger <= chase < target`. Optional trigger-condition prose is audit explanation only and cannot grant or block execution. Core creates one lane-specific `intraday_watch_buy` handoff from that immutable snapshot; Exec watches live prices and enforces trigger/chase, fresh quote, cost, account/exposure, duplicate-order, pause, kill-switch, and current scoped Core market authority. A touch never invokes a provider or decider, creates a re-arm generation, or uses a dispatch-completion flag. Historical WAIT-recheck DB rows remain audit-only and have no runtime reader or execution authority.
- Pre-market master refresh uses the KIS master zip files.
- A background runner checks market state every 60 seconds while the API process is alive.
- With full Codex routing disabled, the same runner drains the durable OpenClaw session-cleanup retry queue on every tick, including while the daily pipeline is active, within `OPENCLAW_SESSION_CLEANUP_RUN_BUDGET_SECONDS` (default 40 seconds) so a slow gateway cannot strand the runner thread. Cleanup captures the immutable OpenClaw generation and Codex thread identity before using generation-conditional `sessions.delete`; it never edits OpenClaw SQLite state directly. After every binding owner is gone, online Core only finalizes when both the native Codex row and exact rollout are already absent. If either remains, Core keeps the row retryable as `native_delete_requires_offline_maintenance`; only the external maintenance controller may run the official native hard delete after Gateway is stopped and its port is down. New OpenClaw dispatches fail closed before creating a session when the filesystem containing `OPENCLAW_STATE_DIR` has less than `OPENCLAW_DISPATCH_MIN_FREE_BYTES` free (default 20 GiB); cleanup retries continue so capacity can recover without deleting active state.
- Role-boundary cleanup also bounds native-identity prequeueing, including filesystem reads before SQL deadlines apply. An unconfirmed prequeue remains a visible cleanup failure with its session keys uncleaned; it does not hold completed model output or the next role. One blocked prequeue worker is allowed per orchestrator until it returns.
- `GET /eod/status` exposes the runner heartbeat, last tick result, staleness threshold, in-flight steps, and timeout cooldowns. Treat `background_runner.status=stale`, `staleness.is_stale=true`, or `task_alive=false` while enabled as an orchestration-health failure. The `job` block is labeled legacy/manual capture; the current automatic daily pipeline is the separately labeled `pykrx_auto` block.
- During `PREOPEN`, it refreshes the daily master if needed.
- During `PREOPEN`, it also refreshes the persisted signal-decider next-open execution plan for the current trade date when account targets are configured.
- When `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=dispatch`, the same `PREOPEN` loop translates eligible next-open rows into normalized exec plan items and dispatches them to `kai-trading-exec` once the clock reaches 08:00 KST, using stable plan/item keys for idempotent redispatch.
- The pre-open refresh re-evaluates every non-terminal row against the latest actionable KRX-scoped snapshot, corrected daily bars, PyKRX enrichment, active-policy state, account targets, and deterministic `next_open_preopen_policy_v1` fingerprint inputs. It never inherits stale buy authority from an earlier scheduler tick. The fingerprint binds the integration mode, cost-evidence contract version, server non-spread cost, confidence/expected-return/reward-risk thresholds, and exact account label/reference/budget; confidence and expected-return settings must be finite and within their validated safety bounds. Terminal dispatched/submitted history remains immutable. Late terminal decider feedback adds or updates rows on the next scheduler tick. During the same target-date `OPEN` session, a complete trigger-gated WAIT snapshot from either independent lane may hand off as `intraday_watch_buy`; it remains monitor-only until Exec observes the declared live trigger and passes current quote freshness, chase, cost, aggregate portfolio/exposure, kill-switch, and current scoped Core market authority. An ordinary signal-decider `next_open` BUY and an unconditional short-term buy remain expired after open. Immediately before dispatch, Core requires the persisted monitor row's limit order type, monitor eligibility, handoff state, execution mode, and trigger/chase/target/stop values to match the exact decision snapshot; drift becomes a contract error with no market-order fallback. During `OPEN`, dispatch mode repeats the incremental refresh and idempotent handoff before readback so a pre-open outage or restart cannot silently omit monitoring candidates.
- If Exec already accepted part of an account/agent group, Core sends only newly pending rows under a deterministic `-delta-<key>` plan id. This avoids the create-only Exec API's duplicate-plan conflict while keeping retries idempotent.
- Signal-decider, short-term-decider, and exec-agent handoffs now carry `decision_input_quality_context`, a deterministic buy-quality envelope that separates data quality, market/setup edge, execution feasibility, and final judgment. Operators should treat stale/fallback quote evidence and missing raw source turnover as hard blocks or major discounts in that envelope; missing news/disclosure context is secondary and neutral by default. The envelope is explicitly free/current-data-only (`paid_api_dependency=false`): missing provider data should be encoded with provenance and conservative gates, not solved by assuming paid APIs.
- Core bounds verbose advisory handoff context before v4 dispatch (`decider_handoff_context` at 12 KiB and entry `risk_context` at 32 KiB), records a digest of the complete source, and carries the sizing-critical flow/short-selling/sector/market-breadth context as a separate bounded object. Delegated gate structures are never admitted to the lossy nested-compaction allowlist; if their exact shape cannot fit, dispatch fails closed instead of silently weakening an execution fence.
- Executable spread evidence expires after `KIS_REALTIME_PRICE_STALE_AFTER_SECONDS` (default `30`). It requires the exact provider table set for one source context (`current_quote_cache` + `quote_snapshots`, or `current_kis_intraday_snapshot_cache` + `kis_intraday_snapshots`), a timezone-aware same-market-date timestamp, and a positive coherent price/bid/ask/spread bundle. Extra tables, mixed quote/intraday components, zero or crossed books, future timestamps, and stale observations are non-authoritative.
- Signal-decider and short-term-decider candidates are independent execution lanes. One lane's WAIT, reject, missing result, or stale context never changes the other lane's eligibility, quantity, trigger, target, stop, or handoff. New plans do not construct or persist an opposite-lane alignment gate. Historical alignment fields, when present on old rows, are non-authoritative audit evidence and are removed from outbound Exec decision input without deleting the row's own sizing context. Shared account, symbol, notional, exposure, quality, pause, kill-switch, and current Core market-authority gates remain aggregate and authoritative.
- A plan row blocked as `decision_input_generation_changed` still has a latest candidate, but its durable source/policy/eligibility/prior-decision/upstream evidence no longer matches; regenerate or repair that authority before dispatch. `candidate_removed` means the latest candidate itself is absent. Do not bypass either fail-closed state merely to populate Exec monitoring.
- Agent-feedback eligibility treats only an eligible prior-source-date execution row as an active watch. A blocked row or a row produced from the market date currently being validated is downstream output, so it cannot force-include itself or invalidate its own durable decision-input fingerprint.
- Agent-context completeness follows the role-specific decision cohort. A short-term candidate requires its selected short-term scope and a signal-decider candidate requires its selected signal-decider scope; it does not fabricate a missing opposite-role requirement when the completed parent run intentionally used different role symbol scopes.
- Next-open authority reconstruction scans immutable snapshot routing/lineage columns plus bounded scalar JSON projections for tactical action and explicit market claims, then hydrates the full JSON payload only for the selected snapshot IDs in the same transaction and verifies an exact authority token. The bounded projections let the post-open loader distinguish trigger-gated watches without loading every historical snapshot payload. Feedback-run request/summary JSON is each fetched once per row and narrowed in process, avoiding repeated PostgreSQL detoast/parse work while preserving the same authority fields. This keeps the final Exec fence fail-closed without reading every historical snapshot TOAST payload.
- During `OPEN`, the `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=disabled` compatibility path can inspect Core-local next-open plans, but signal-decider buys remain ineligible because Core has no execution-time quote/cost recheck. A source-day quote and the non-spread allowance do not authorize submission; use Exec dispatch for live trigger-time full-cost validation.
- During `OPEN`, if `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=disabled`, core also evaluates linked next-open positions against persisted signal-decider target/stop thresholds and submits intraday auto-sell market orders when the live KIS quote crosses a configured exit rule.
- During `OPEN`, if `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=dispatch`, core does not place those live signal-decider orders itself. Instead it refreshes the core-owned exec read model from the exec runtime APIs so operator and web views can read dispatch/runtime/order/execution state without double-submitting live actions from core.
- Apply migration `20261218_0093` before starting Core. With the background runner or realtime quotes enabled, Core maintains one passive WAIT display record per KRX session in `monitoring_wait_views`. The deployed single Uvicorn worker owns the maintenance loop and in-process cache. A single local revision query runs at startup and about once a minute. Only a missing or changed session requires full validation. An observed discrepancy in live WAIT membership also wakes the validator. Check `market_date`, `source_market_date`, `built_at` and `json_array_length(observations)` when diagnosing a partial dashboard. An unchanged build time is normal. On failure the previous rows stay visible with incomplete coverage until a successful retry. No operator action or agent replay is needed for a transient error.
- Execution runtime dashboard reads (`/execution/runtime/daily-board`, `/execution/runtime/monitored-symbols`, and `/execution/runtime/symbols/{symbol}`) are cache-first/local-read-model paths. `refresh=true` no longer waits for exec/KIS readback in the HTTP request; it schedules one bounded, debounced background refresh and returns the current read model with `freshness` and `refresh` metadata for stale, partial, refreshing, timeout, or unavailable states. The background readback timeout defaults to 30 seconds because one plan can require several serialized Exec reads; the browser request remains nonblocking. Daily-board and symbol-detail rows include compact `today_activity` fields so Today bought/sold views can use selected-date buy/sell fills instead of inferring side from lifecycle intent.
- KIS intraday execution-context snapshots are a separate credential-aware capture lane. They do not run inside the PyKRX/DART EOD jobs, and the manual/API collect path safely returns `status=disabled` when KIS credentials are unavailable or the feature toggle is off.
- Macro context refresh is a slow-moving contextual input lane. It uses no-key World Bank indicators by default, reports optional FRED as disabled unless `FRED_API_KEY` is configured (with a key it adds ten US/global series and threshold labels including `global_risk_label`; see `docs/API_BUILD_ORDER.md`), and must be treated as background context only, not a direct buy/sell signal. Inside the global cooldown, it still retries configured series that are missing or individually due and reports the exact subset under `retry_scope`; recent series are not fetched again. Idempotent provider reads use bounded same-run retries for transport failures and HTTP 408/425/429/5xx responses, with audited attempts and a capped `Retry-After`; authentication, other 4xx, malformed payloads, and semantic no-data responses fail fast. The same boundary protects Naver news and DART reads, while KRX master downloads and KIS ranking reads use equivalent local read-only retry guards. No stage-wide, model/session, DB-write, Exec, or order retry is implied.
- A FRED CPI `"."` is valid missing data, not a fetch failure. YoY falls back only to an exact same-month previous-year pair, preserving the chosen month and the missing-period reason in `availability`. If no pair exists, `observations_unavailable` records a completed read with unavailable data, without inventing a value or failing either daily pipeline path. For example, [BLS did not publish October 2025 CPI during the shutdown](https://www.bls.gov/cpi/additional-resources/2025-federal-government-shutdown-impact-cpi-faq.htm), so October 2026 YoY cannot use that base. A later valid release advances normally. Inspect `/macro/context` and the individual refresh series status; repair only the affected series, and preserve already completed agent feedback and execution plans.
- External context provider registry is currently a foundational internal service (`app.external_context`) rather than an HTTP route. Providers declare supported context keys, TTL, minimum refresh interval, source status, source URL/upstream endpoint, and last success/error metadata. The in-process store can serve fresh cached payloads before TTL expiry, force refreshes bypass TTL while still honoring provider refresh guards, and provider errors preserve the last good payload as stale metadata.
- After the configured closing buffer (normally 20:10 KST), the daily scheduler checks only that trading date. On weekends and holidays it checks only the latest valid KRX session. The scheduled path includes `pykrx_enrichment` after price collection. At `PREOPEN` only the immediately preceding KRX session is eligible. If the calendar cannot establish that date, the admission is deferred. Neither a failed history scan nor an older repair can hold the daily task or set its retry timer. Trading ticks during `OPEN` do not inspect historical recovery. Current plan, price, account and risk checks remain mandatory for trading.
- After the daily decision-support deciders complete, the same EOD chain immediately refreshes the persisted next-open execution plan for the next KRX open date. This closes the overnight gap where buy snapshots existed but `signal_decider_execution_plan_items` remained empty until the PREOPEN scheduler. The refresh is idempotent and only materializes plan rows; normal PREOPEN/OPEN dispatch timing and execution safety gates remain unchanged. It fails closed when a candidate's role/symbol scope is incomplete, unknown, or unavailable. Inspect `summary.agent_context_completeness`: `status` is readiness across the visible candidates, `cohort_status` is the full retry-cycle cohort, and `candidate_set_definitive=false` means failures elsewhere may still have omitted candidates. Every row stores its own candidate-specific authority fingerprint, so one incomplete symbol does not block an independently complete symbol. Versioned retry parents accept only child runs explicitly linked by `parent_run_id`; a late child from an older parent cannot replace the current cohort. A versioned reuse must name the exact role/symbol under `reused_symbols_by_role` and bind `feedback_run_id`, `feedback_received_at`, available `feedback_id`, plus immutable decision identity (`decision_snapshot_id`, or its content fingerprint, and optional observed time) under `reused_feedback_evidence_by_role`. That evidence must resolve to the immutable snapshot actually selected by the immediately preceding applicable parent, so a mutable feedback receipt, late callback from an older parent, or older sibling retry cannot regain BUY authority. Non-versioned legacy rows may use snapshot creation time only when their feedback receipt is null. A requested result with neither a new snapshot nor valid exact evidence is a tombstone. An abandoned or stale-running newer parent or child is a fail-closed barrier instead of reviving an older BUY cohort; equal start times are ordered by the durable row id. Recover by completing a newer retry cycle rather than editing lineage rows. Refresh and pre-dispatch checks revoke or block stale BUY authority when this evidence changes. Both decision-support roles are invalidated when their upstream summarizer feedback changes; short-term decisions do not bypass this freshness rule.
- A decision snapshot is actionable for next-open-at-open authority only when its canonical observation time (`feedback_received_at`, with `created_at` allowed only for legacy rows that have no receipt time) is strictly before the target KRX session open. A snapshot observed at or after that open remains a tombstone for unsolicited signal-decider BUYs, signal BUYs with `entry_price_basis=next_open`, short-term `scalp_buy_candidate`, replay, evaluation, calibration, prior-positive eligibility, and policy-candidate reads; none of those paths may revive it or fall back to an older snapshot. The sole live-planning exception is a same-day KRX `OPEN` terminal decision whose original immutable snapshot is a complete trigger-gated WAIT contract; it may become `monitor_candidate` / `awaiting_trigger` / `intraday_watch_buy`, never retrospective next-open market-order authority. Fresh live quotes, trigger/chase ranges, exact durable row/snapshot contract, account and portfolio risk, kill switch, and current scoped Core market authority remain mandatory at execution time. Once the target session is no longer `OPEN`, the late-watch exception closes and the tombstone contract applies again.
- `signal_decider_evaluations` is not part of the automatic after-close chain or execution readiness. Run it explicitly through the stage API or maintenance command when an evaluation refresh is required; review-calendar maintenance remains separate.
- API startup also runs a bounded recent signal-decider evaluation catch-up from the latest stored price-bar trade date so deploys or migrations can backfill mature horizons without waiting for the next close.

A locked numeric recovery for a known automatic EOD can also resume during a weekend or exchange holiday. Core must confirm the current closed KST date and every intervening date using the KIS calendar. Only the latest completed session qualifies. Keep the frozen EOD membership and original market date. Eligible missing stages are the market risk filter, DART refresh through that date, and signal features rebuilt from stored inputs. KIS risk flags are observed at recovery time. Their observation timestamps cannot prove the flags at the original close. Standalone risk and ranking collection, older dates, and fallback calendars retain the existing restrictions. A later PREOPEN check selects remaining gaps only. Summaries, decisions and plans still require a separate explicit request after numeric publication.

Before the next KRX open, a delayed daily run rebuilds required DART evidence for the immediately previous trading session using its receipt-date cutoff, then publishes signal features from stored bars and factors without requesting current KIS rankings. A completed numeric recovery can still contain deliberate weekend skips. During PREOPEN the scheduler selects the immediately preceding session by exact EOD ID and rechecks the opening window before dispatch. It resumes only the verified missing market risk, DART and stored signal stages together on the frozen membership. It keeps existing prices and completed stages. This recovery cannot start agents or create an execution plan. Scheduled stored-signal admission is captured before collection I/O and survives crossing the open, while existing agent and execution expiry gates remain unchanged. Older sessions and recovery first admitted after open retain their current-only safety gates; optional news, macro and intraday context stay safely skipped during point-in-time recovery.

An explicitly requested inherited summary retry keeps its original point-in-time mode as part of the parent reuse contract, even when the surrounding next-day pipeline uses point-in-time recovery. Source/cutoff/scope validation, current-only collection guards and execution expiry remain in force; this does not authorize replaying unrelated stages.

Scheduled recovery selects only unresolved numeric stages. Repairing prerequisites leaves saved feedback unchanged. Generic downstream retry metadata alone cannot reopen completed enrichment or certify completion. `followup_recovery_scope_unavailable` means the stage/symbol repair proof is missing; inspect that proof rather than forcing the full daily process. Published nulls and terminal optional degradation retain their existing meaning.

After the latest session has reached a terminal collection state, the scheduler may start a separate historical process at most once per 30 minutes. It checks for outstanding work in the previous four sessions, rechecks the latest session and market state, and admits one exact numeric recovery using the original automatic EOD ID. It has a separate database pool and PyKRX client. The process has a 15-minute deadline and requires a full minute of additional headroom before midnight KST. It cannot run at PREOPEN or OPEN. Shutdown reaps the worker. A timeout can leave an interrupted attempt for normal reconciliation under the same date lock. The daily status reports the latest session, and older repair results remain in the run history for their own dates.

Migration `20261219_0094` adds `krx_calendar_days`. Before starting the new release, apply it with `python -m alembic upgrade head` from `apps/api`. The default calendar provider reads a memory cache, then a bounded range from PostgreSQL, then KIS on a miss. A validated KIS page populates open and closed dates together. Current and future entries expire six hours after observation, including across restarts. A past entry observed on or after its KST date can be reused indefinitely. Conflicting rows and fallback calendars never establish KIS authority. Missing prices cannot prove a holiday. Historical PyKRX date lookups can reuse a confirmed open day with a matching stored PyKRX reference bar. New collection still verifies provider availability.

A technical snapshot interruption before the first publication can resume from the frozen price set only when the failed automatic pipeline and collection link to each other, enrichment proves success for that exact set and no technical or action rows exist for the date. Partial publication still requires a verified retry list. A PostgreSQL statement timeout during the sector reference lookup gets one smaller-batch retry with the same cutoff. A second failure stops publication.

Automatic recovery discovery charges the normal five-attempt limit only for runs that did not make verified progress. Once the raw count reaches the limit, Core validates the saved stage partitions and checks the source date, EOD ID, recovery run ID, single stage, terminal run status and selected symbols. A completed or partial attempt with verified success or terminal exclusions preserves retry capacity. Invalid evidence receives no credit. The separate one-time continuation and repair checks retain their original raw attempt counts.

If the first momentum read fails before publication, the scheduler can reconstruct pending work from the frozen price membership and verified DART and Piotroski partitions. Both primary progress records must end at the same failed stage with zero work. The linked price rows must match, and any existing factor, signal, feedback or plan output prevents this recovery. Price factors keep their full cohort. Financial factors and later stages advance only on proven inputs. The next unattempted factor or signal may proceed on the next scheduler tick after verified factor progress. Repeat attempts retain their backoff.

If a stored scheduled summary, decider or next-open stage is `completed` but the
status view reports `partial` or `blocked`, inspect the completion evidence before
running recovery. Scheduled and explicit stages use the same completion-proof
validators. Older completed scheduled results can be validated during a read
without rerunning agents or changing their stored feedback. Missing proof fields
are distinct from invalid proof fields: conflicting run/date/cutoff, incomplete
role scopes, missing typed decisions and incomplete plan manifests remain closed.
A completed plan can still have every item excluded by the confidence threshold;
processing completion does not authorize an order or activate an Exec handoff.
Later subset recoveries may move these completed records into official stage
history; the reader validates their original lineage without replaying them.
A terminal partial summary can also supply a proven completed intersection for
downstream work while its failed symbols and whole-stage partial status remain
unchanged.

Technical/action partial repair uses the original stage-bound partition: `stages=[stage]`, `symbols=retry_debt_stock_codes`, the full selected `exact_membership_symbols`, and `recovery_parent_scope_outcome`. Its `recovery_stage_scope_outcome` wrapper also binds `market_date`, `eod_collection_run_id`, and any `deferred_stage_outcomes`. The executor publishes only repaired symbols and persists unfinished omitted stages under `deferred_recovery_stage_outcomes` so a restart can continue without replaying repaired stages. A stage-wide global read, such as market-level enrichment, remains distinct from symbol-level writes; do not infer its failed components from a stock count.
- Database persistence stores symbol master data, tracked symbols, quote cache/history, market status snapshots, the current market snapshot cache, durable Korea Exim FX snapshots for request-time USD/KRW fallback, macro context observations, EOD bars, EOD run records, persisted daily price contexts, daily PyKRX enrichment rows, daily technical/action snapshots, KIS daily signal features, KIS intraday snapshot history/current-cache rows, KIS daily market-risk snapshots, persisted daily market-risk filter results, persisted daily momentum factor results, persisted daily low-risk factor results, persisted daily beta factor results, persisted daily advanced value factor results, persisted daily unified value factor results, persisted daily composite factor results, persisted daily market participation context, and stored day-based trending ranks.

## Database bootstrap

Before first startup on a fresh machine, from `apps/api`:

1. `pip install -r requirements.txt`
2. Create the Postgres database and user referenced by `.env`
3. `alembic upgrade head`
4. `python -c "from app.main import app"`

## Database pool operations

`GET /health` reports configured capacity and current checked-in, checked-out,
and overflow counts. Health checks are single-flight, so overlapping probes
fail fast instead of stacking connection attempts during an outage.
Connections are pre-pinged, recycled after
`DB_POOL_RECYCLE_SECONDS`, and use LIFO reuse by default so idle server-side
connections can expire cleanly. Size `DB_POOL_SIZE + DB_MAX_OVERFLOW` against
the total number of API/worker processes, not one process in isolation.

JSON-heavy signal-decider realized-outcome, evaluation, and calendar-review
upserts are committed in chunks of 10 rows. Keep these transactions small so
locks, statement memory, and checked-out connections are released between
chunks while the daily pipeline is active.

Check logs for long checkout warnings before increasing capacity. A long-held
transaction or upstream call inside a database session will otherwise consume
any larger pool too. `DB_POOL_WATCHDOG_CANCEL_ENABLED` remains off by default;
when explicitly enabled, the watchdog only cancels known read-only analytics
queries older than the configured threshold and never cancels write queries.

## Deployment migration hygiene

Revision `20260911_0081` is a coordinated Core/Exec authority migration. Use
this order:

1. Pause delegated dispatch, then drain every Core database writer and
   background process.
2. Create a compressed PostgreSQL backup with `pg_dump -Fc`; verify it is
   non-empty and readable with `pg_restore --list`.
3. Upgrade Exec first through `202609110003`, start it paused, and verify its
   schema/runtime readiness.
4. Upgrade Core through `20260911_0081` with exactly one migration owner.
5. Start Core while dispatch remains paused, reconcile every pending authority
   outbox row, then verify a mock or paper authority observation and matching
   Exec ACK.
6. Resume only after the existing runtime, kill-switch, applicable market-authority,
   account-drawdown, and authority fences have been reviewed independently.

Once either `0081` table contains authority or outbox evidence, do not run the
migration's destructive downgrade. Restore the verified backup or fix forward.

Use these commands from `apps/api` when you want deploy-time schema checks to fail early and explain drift more clearly:

1. Preflight before upgrade or restart:
   `python3.11 -m app.internal.deploy_hygiene preflight --format text`
2. Runtime schema drift preflight when write-heavy workflows fail or before declaring them healthy:
   `python3.11 -m app.internal.deploy_hygiene schema-drift-preflight --format text`
   or through the internal ops surface:
   `python3.11 -m app.internal.ops schema-drift-preflight`
3. Explicit head gate for a deploy:
   `alembic upgrade head`
   `python3.11 -m app.internal.deploy_hygiene preflight --require-head --format text`
4. Restart the API.
5. Post-restart smoke:
   `python3.11 -m app.internal.deploy_hygiene smoke-check --base-url http://127.0.0.1:8000 --format text`

Notes:

- This release expects one Core Alembic head, `20260911_0081`; that revision adds the transaction-bound Core buy-authority state/outbox. Pair it with Exec head `202609110003` before enabling OPEN dispatch.
- The preflight is intentionally non-destructive. It does not mutate schema state.
- The migration preflight includes the runtime schema drift result. It blocks on schema drift when the database is expected to be at Alembic head, including the `--require-head` deploy gate.
- The preflight now also reports whether `/market/snapshot` is runtime-ready before restart, including the resolved KIS environment and any missing required secrets.
- The preflight now also reports whether `/portfolio/summary` is runtime-ready before restart, including whether `PORTFOLIO_ACCOUNT_REFERENCES` is present and whether production is still pointed at the mock KIS environment.
- The duplicate-table warning is heuristic by design: it flags live tables that overlap with still-pending unguarded `create_table(...)` revisions, which is the common `alembic_version` lag pattern behind repeated `DuplicateTable` deploy failures.
- The smoke command now exercises `/portfolio/summary` in addition to `/health`, `/eod/freshness`, and `/market/snapshot`, and it fails when portfolio sync is still `not_configured` after restart.
- The smoke command automatically sends `Authorization: Bearer <token>` when `UPSTREAM_BEARER_TOKEN` is set in the current shell environment.

For legacy gateway deployments only, verify both versioned OpenClaw instruction
contracts from the repository root before starting Core. Skip this gateway check
when `KRX_DAILY_CODEX_ENABLED=true`.

```bash
python3.11 scripts/sync_openclaw_runtime_contract.py --check --agent signal-decider
python3.11 scripts/sync_openclaw_runtime_contract.py --check --agent short-term-decider
```

Any status other than `match` blocks deployment. The check is read-only and
reports hashes without printing contract content. Use `--install` only after
reviewing the versioned template, then rerun `--check`; installation changes
only that workspace's `AGENTS.md` and never enables dispatch or alters trading
state.

### Gateway maintenance during daily agent work

Before restarting OpenClaw, require zero queued/running daily, EOD and agent-feedback
runs. Check `openclaw gateway call gateway.restart.preflight --json` and the
gateway status `shutdownBudget.activeWork` / `writeCustody`; every work counter
must be zero. Hold an idle suspension with
`openclaw gateway suspend --request-id <maintenance-id> --json` and require
`status=ready` before service maintenance. Release the returned suspension ID
with `openclaw gateway resume <suspension-id> --json` afterward. Do not force,
skip deferral or restart while a recovery worker is running.

Check the effective supervisor timeout with `launchctl print`, not only the
plist: this host still reports 60 seconds after freshly loading a plist that
requests 330 seconds. A nominal startup drain budget cannot protect a longer
in-flight model request from that effective shutdown limit. Idle admission is
the maintenance gate, regardless of the requested timeout.

For a partial agent chain, preserve the original date, knowledge cutoff and
role-specific scope. Repair only missing summary role/symbol pairs, then only
failed or unattempted decider pairs; keep successful feedback and snapshot IDs
unchanged. Bind subsequent daily decider selection to its exact source summary
run, rather than reranking the universe after summaries finish. A validated
reply recovered from the original request marker needs no new model call.
Ordinary authorization failures and malformed replies remain failures.

### Daily agent stalls after an external-storage move

Separate durable state from executable and temporary-file placement. On this
macOS host, external-storage file opens and the bundled Codex executable stalled
during the November 18 recovery; Gateway health alone did not prove inference
worked. Keep `OPENCLAW_STATE_DIR` on its physical, mounted directory: the bounded
contract/session readers intentionally reject a symlinked state root.

Use the macOS default local `TMPDIR` for disposable Gateway files. If the native
Codex executable stalls, select an identical internal copy with the supported
`OPENCLAW_CODEX_APP_SERVER_BIN` service environment setting, provided
`appServer.command` is unset. Preserve the package version, hash, executable mode
and all security attributes; do not clear quarantine or weaken permissions.
Keep agent homes, databases, credentials and completed feedback in place.

After the idle maintenance gate above, validate the selected binary's bounded
`--version` and agent-context initialization, then require a valid summary
receipt persisted by Core. Check the effective environment in both the running
Gateway and its LaunchAgent. A foreground recovery does not establish managed
startup: restore and verify the LaunchAgent separately once work is idle, and
restore the normal `EOD_AUTO_PYKRX_ENABLED` setting before restarting Core.

An interrupted summary can expand the general downstream retry scope beyond
market-risk debt. Compare that general scope with the validated admission
partition; retry only the partition's exact market-risk failures and preserve
other unfinished stages. Never remove debt or widen model scope to clear a
`market_risk_admission_partition_mismatch` block. Reconcile a recovered risk
scope with its linked publication before the next poll, and require each
unfinished stage's own publication before clearing its debt.

For frozen decider scopes, completion uses the exact source-bound role assignments
and their union as the admitted decision cohort. Summary symbols assigned to
neither decider are not failures or entry-economics exclusions. Preserve the
validated `source_summary_scope` in the native result when reconciling completion;
do not reconstruct it from later funnel diagnostics or rerun successful models.

### Gateway temporary storage on macOS

A startup trace located an event-loop stall in `fs.accessSync` with
`W_OK | X_OK` during terminal-upload staging cleanup on external temporary
storage. Unrelated metadata awaits stopped progressing while that synchronous
call blocked. This proves a filesystem-access stall; it does not establish TCC
as the cause.

For this host, use the idle maintenance gate above and restore only Gateway's
`TMPDIR` to the value of `/usr/bin/getconf DARWIN_USER_TEMP_DIR` in its existing
managed service environment and LaunchAgent `EnvironmentVariables`. Restart the
original managed service and verify its effective `TMPDIR`. Other disposable
Gateway caches that honor `TMPDIR` also use OS scratch. Keep durable OpenClaw
state, agent databases and config on their existing external-storage paths,
with authentication, provider/model settings and security controls unchanged.

Verify Gateway health/readiness and the exact missing model-recovery scope
before declaring recovery complete; preserve completed daily results. Recheck
the effective `TMPDIR` after service reinstall/update: the macOS service
generator currently derives its default temporary directory from the state path.

### Same-version Codex executable on internal storage

After the Gateway maintenance gate above, the [supported binary override](https://docs.openclaw.ai/plugins/codex-harness-reference/app-server-transport#environment-overrides)
`OPENCLAW_CODEX_APP_SERVER_BIN` can select an internal copy of the bundled native
Codex `0.160.0` executable when `appServer.command` is unset. Set only this value
in the existing managed service environment and LaunchAgent environment, using
the literal absolute executable path, including any spaces.

Require the same 241555024 bytes and SHA-256
`112fae7a5a1223e673c8a1791d32338f37df8b527ff1159bb8adac6c4dbf1b4b`;
preserve executable mode and every security xattr, including provenance and
quarantine state, with the source package unchanged. Durable state, databases,
config, agent `CODEX_HOME`, home scope, working directory, model/auth settings
and [ephemeral credential isolation](https://docs.openclaw.ai/plugins/codex-harness-reference/auth#auth-and-environment-isolation)
retain their existing values.

Verify the selected binary's version and initialization in that same agent
context, then require a valid native feedback receipt bound to its original
parent/child scope with prior reused results unchanged. Initialization alone
does not prove model recovery. The latest matched Node LaunchAgent read probe
passed in 9.802 ms; managed Gateway/autostart verification remains pending until
active producers finish. Revalidate binary identity and selection after updates;
full daily completion requires its own native completion proof.

### OpenClaw 2026.10.5 plugin capture copy workaround

The [copy-only patch](ops/patches/openclaw-2026.10.5-plugin-capture-copy-only.patch)
is pinned to OpenClaw `2026.10.5`, build commit
`1b58cb9a1b4f4353e1add63c8506db4d890962e8`. It changes only
`copyPluginSourceFile`'s `clone: "auto"` to `"never"` in
`dist/plugin-generation-source-lookup-Dg6DuWgm.mjs`. The guarded helper retains
nofollow admission, anchored source identity, `maxBytes`, exclusive destination
creation and destination validation. No model or trading settings change.

During the 2026-11-19 KST incident, Gateway stalled synchronously in
`native.copyFileExclusiveSync` while capturing 117–390 KB SDK files on the
external APFS volume. A separate-process 128 KiB fixture exceeded an 8-second
timeout with `auto`; `never` returned method `copy`, 131072 bytes and an identical
SHA-256 in 4.618 ms. This is a host-specific workaround, not an upstream fix.

After the Gateway maintenance gate above, stop Gateway before modifying its
package. From the Core repository root, run this in a subshell; any mismatch
blocks application. Keep the original backup until recovery is verified.

```sh
(
set -eu
openclaw_pkg=/opt/homebrew/lib/node_modules/openclaw
capture_patch="$PWD/ops/patches/openclaw-2026.10.5-plugin-capture-copy-only.patch"
capture_module="$openclaw_pkg/dist/plugin-generation-source-lookup-Dg6DuWgm.mjs"
test "$(node -p 'require(process.argv[1]).version' "$openclaw_pkg/package.json")" = 2026.10.5
test "$(node -p 'require(process.argv[1]).commit' "$openclaw_pkg/dist/build-info.json")" = 1b58cb9a1b4f4353e1add63c8506db4d890962e8
test "$(shasum -a 256 "$capture_module" | awk '{print $1}')" = f5d2a7a135361cd39680344842b825c9f9db2e1524417c3c1297a53ce7913ff8
/usr/bin/patch -C -p1 -d "$openclaw_pkg" < "$capture_patch"
test ! -e "$capture_module.pre-copy-only"
cp -p "$capture_module" "$capture_module.pre-copy-only"
/usr/bin/patch -p1 -d "$openclaw_pkg" < "$capture_patch"
test "$(shasum -a 256 "$capture_module" | awk '{print $1}')" = ec6ab0563cded58c8dea08197bdb9a01293e7b454db78272763d2180051916f9
node --check "$capture_module"
)
```

Restart through the normal maintenance procedure and verify Gateway health and
the original exact missing daily scope. Preserve completed model results. A
package reinstall or upgrade can remove this patch; revalidate the version,
module and filesystem benchmark before carrying it forward.

For rollback, use the same idle/stopped maintenance gate. From the Core root:

```sh
(
set -eu
openclaw_pkg=/opt/homebrew/lib/node_modules/openclaw
capture_module="$openclaw_pkg/dist/plugin-generation-source-lookup-Dg6DuWgm.mjs"
capture_patch="$PWD/ops/patches/openclaw-2026.10.5-plugin-capture-copy-only.patch"
test "$(shasum -a 256 "$capture_module" | awk '{print $1}')" = ec6ab0563cded58c8dea08197bdb9a01293e7b454db78272763d2180051916f9
/usr/bin/patch -C -R -p1 -d "$openclaw_pkg" < "$capture_patch"
/usr/bin/patch -R -p1 -d "$openclaw_pkg" < "$capture_patch"
test "$(shasum -a 256 "$capture_module" | awk '{print $1}')" = f5d2a7a135361cd39680344842b825c9f9db2e1524417c3c1297a53ce7913ff8
node --check "$capture_module"
)
```

### OpenClaw 2026.10.5 configured search-provider scope

The [configured search-provider patch](ops/patches/openclaw-2026.10.5-configured-search-provider-scope.patch)
uses the same OpenClaw version/build pin as the copy workaround above. An explicit
search provider with one unique manifest owner passes that plugin ID to fallback
loading. This avoids loading unrelated web providers and their transitive ACP
plugins during secret preparation. Bundled-owner precedence, origin/security
checks, fetch discovery, ambiguous or missing owners, and autodetection retain
their existing behavior. Provider configuration and model settings are unchanged.

The original native preparation exceeded a 20-second subprocess limit while
loading six providers for configured DuckDuckGo. The patched native preparation
completed in 7.568 seconds, selected DuckDuckGo, and resolved 19 auth stores with
zero warnings or degraded stores. The isolated probe blocked HTTP/fetch and did
not activate the prepared snapshot. After restart, verify Gateway health separately.

Use the stopped maintenance, backup, dry-run/apply and reverse-patch rollback
procedures above, substituting these module/patch paths and both hashes. Use the
backup suffix `.pre-configured-search-scope` instead of `.pre-copy-only`.

| Field | Value |
| --- | --- |
| Module | `/opt/homebrew/lib/node_modules/openclaw/dist/runtime-web-tools-jL0u7fOn.mjs` |
| Patch | `ops/patches/openclaw-2026.10.5-configured-search-provider-scope.patch` |
| Baseline SHA-256 | `cab1c4539a398c028cc7ce03401ba005f76583f4d2fb4ff72296b7072e225106` |
| Patched SHA-256 | `5c06ff85164ab057260169d0bb211fc21e7118d5fc0d438c2362ffba083ff24f` |

This changes a different module from the copy workaround; hash and roll back each
independently. Revalidate both patches after any package reinstall or upgrade.

### OpenClaw 2026.10.5 readable native-catalog config

The [catalog-read patch](ops/patches/openclaw-2026.10.5-readable-catalog-config.patch)
uses the same version/build pin above. `hasReadableNativeCatalogConfig` stalled
in `accessSync(R_OK)` on the external config. After the existing `lstat`/`stat`
regular-file admission, macOS processes with matching real/effective UID and GID
probe with `O_RDONLY | O_NONBLOCK`, confirm the opened descriptor is a regular
file with `fstat`, and close it in `finally`. Other platforms and differing
real/effective IDs retain `accessSync(R_OK)`. The probe reads no file contents
and changes no permissions.

The actual external-config probe returned readable in 0.032 ms with one open,
one close, zero access calls and zero content reads. All 19 private fixture
checks passed, including mode-000 denial, symlinks, FIFOs, path races, descriptor
cleanup, and platform/identity fallback.

Reuse the stopped-maintenance apply/rollback procedure above with these values
and backup suffix `.pre-readable-catalog-config`:

| Field | Value |
| --- | --- |
| Module | `/opt/homebrew/lib/node_modules/openclaw/dist/registry-HOGUZGcB.mjs` |
| Patch | `ops/patches/openclaw-2026.10.5-readable-catalog-config.patch` |
| Baseline SHA-256 | `abc7531223afc0b3e0bb74cdb93a68b7a47e1a1d71f660b02e6a432c96b9bc5d` |
| Patched SHA-256 | `b32ee100bbf66faf317368e4099715b3eb925488bce56f6a88131239728844b9` |

## Runtime write-path schema drift diagnostics

When an EOD, DART, signal-decider, or execution write path fails, debug in this order:

1. Reproduce the real write path that failed, preferably through `python3.11 -m app.internal.ops ...`, so the same SQL conflict target and payload shape are exercised.
2. Inspect runtime schema constraints with `python3.11 -m app.internal.ops schema-drift-preflight`; if it blocks, compare the reported table, primary key, unique constraint/index, and foreign-key details against the expected migration.
3. Only after the write path and schema objects are verified should you debug providers, credentials, upstream payload content, or rate limits.

The schema drift preflight is diagnostic only. It never creates tables, adds constraints, stamps Alembic state, or mutates production schema.

## Duplicate-table drift recovery

If the preflight flags likely drift, or `alembic upgrade head` fails with `DuplicateTable`:

1. Stop automatic restart or migration retries for that deploy.
2. Inspect the flagged live table, indexes, unique constraints, and foreign keys against the pending migration file.
3. Only if the live schema materially matches the intended migration boundary, run `alembic stamp <matching_revision>`.
4. Use `alembic stamp head` only when every still-pending revision is already reflected in the live schema.
5. Rerun `python3.11 -m app.internal.deploy_hygiene preflight --require-head --format text`.
6. Restart the API and rerun `python3.11 -m app.internal.deploy_hygiene smoke-check --base-url http://127.0.0.1:8000 --format text`.

If schema parity is not clean, write a corrective migration instead of dropping tables in place.

## Optional TimesFM 3.0 decision evidence

See [TimesFM 3.0 setup, preview, and latency measurement](docs/TIMESFM3_INTEGRATION.md).
Provision the native Apple Silicon worker and pinned checkpoint, then preview a
finalized KRX symbol from stored prices. On Darwin/arm64, `start-api.sh`
automatically enables an executable `var/timesfm-venv/bin/python` and supplies its
absolute path when the corresponding TimesFM settings are unset. Explicit
`TIMESFM_ENABLED=false` disables it; explicit process-environment values override
`.env`. Direct Python/CLI runs retain the disabled setting default and need the
explicit environment settings documented in the setup guide. No database
migration is required.
Model loading happens once per uncached batch; the official inference benchmark
does not describe the full Core request time. The existing request snapshots keep
`forecast_evidence.timesfm3` and its source/evidence hashes. Missing forecasts are
optional, and generic context GETs never invoke MLX.
Both automatic and manual/recovery daily runs perform this work inside the
`signal_decider` stage after summary/reuse/price checks and before final decider
dispatch. Inspect `substeps.timesfm_forecast` through `GET /eod/pipeline/live` for
the latest role/batch's availability counts, reasons, original cutoff, and current
elapsed time. These are forecast diagnostics, not parent-stage success counts.

## External-news point-in-time integrity

- Apply migrations through `20260906_0079` with `python3.11 -m alembic upgrade head` before collecting or reading external news. Revision `0078` adds article-to-symbol associations; `0079` adds append-only classifier versions.
- Article rows are immutable; repeated provider IDs or URLs may add an idempotent row in `external_news_item_symbols` but must not rewrite title, payload, `published_at`, or `collected_at`.
- Historical symbol reads require the article observation, its `associated_at`, and the selected classifier version's `classified_at` to be earlier than the exclusive knowledge cutoff.
- `external_news_enrich` inserts the current classifier version for legacy rows into `external_news_item_classifications`; it never rewrites an article. Replays are idempotent per article/version. Change the classifier version before changing classification semantics—existing versions must remain immutable.
- Embedded `payload.classification` values have no trustworthy availability timestamp and are not exposed as decision evidence. After deployment, run the normal `external_news_enrich` stage once to create timestamped sidecars for recent legacy rows.

## Daily pipeline live progress (no DB)
Watch a running daily pipeline without querying Postgres:

```bash
curl -s -H "Authorization: Bearer $UPSTREAM_BEARER_TOKEN" http://127.0.0.1:8000/eod/pipeline/live | jq '.active_run | {run_id, current_stage, elapsed_seconds, stages: [.stages[] | {stage_id, status, processed, total, percent, eta_seconds, current_substep}]}'
```

```bash
tail -f apps/api/var/log/daily-pipeline-live.jsonl
```

```bash
jq '.active_run.current_stage' apps/api/var/pipeline-live/current.json
```

- Every run/stage start, per-item progress, heartbeat, sub-step and finish is mirrored into memory, the atomic snapshot `apps/api/var/pipeline-live/current.json` and the JSONL event log (milestones only). Operator CLI runs write the same snapshot, so the API endpoint shows them too (`origin: snapshot_file`).
- A grouped `pykrx_universe_refresh,price_collection,pykrx_enrichment` call keeps only `pykrx_universe_refresh` "running" in `daily_pipeline_stage_runs` while it collects ~2,700 symbols (about 15–20 minutes); the live view's `collection_stage` and the mirrored `price_collection` counts show the real position, so do not treat that row as a hang.
- `stale_suspected: true` means a running run has had no update or heartbeat for 15 minutes (for example a killed process). Check the process before acting; a killed operator run leaves `daily_pipeline_runs`/`eod_collection_runs` rows in `running`, which deduplicates (skips) the next run for that date until they are terminalized.
- Override paths with `DAILY_PIPELINE_LIVE_DIR` / `DAILY_PIPELINE_LIVE_LOG`. Tests point both at a temp dir (`apps/api/conftest.py`).

## Market and business-line news topics
- `app/market_news/catalog.py` holds 46 NAVER News Search queries (Korean market, US, global, Korean business lines). Each topic lists the business-line keys it speaks to.
- The background runner collects them every `MARKET_NEWS_COLLECT_INTERVAL_MINUTES` (default 60) regardless of the trading pipeline; about 46 requests per run against NAVER's 25,000/day quota. Missing NAVER credentials skip collection.
- Rows live in `market_news_items`, unique per topic and URL. `first_seen_at` is the point-in-time cutoff; reads (`GET /external/news/market`) never call NAVER.
- Backfill older articles once with `POST /external/news/market/collect?pages=10` (≈460 requests; NAVER returns at most the newest 1,000 per query).
- Context only: no trading gate reads these rows.

## Business lines (DART industry codes)
- `python -m app.market.business_line_profiles` (from `apps/api`) fetches each active KRX equity's KSIC industry code from the DART company overview (one request per company, 0.12 s apart; ~2,800 requests, about 45 minutes on a slow DART day, inside the 20,000/day key limit) and classifies it into one of 42 business lines (`app/market/business_lines.py`). Corp codes come from stored DART snapshots; no KRX calls.
- Order of precedence: curated large-cap overrides (filed codes that mislead, e.g. Samsung Electronics KSIC 264, bank groups 64992) → longest KSIC prefix → KRX sector → `other`.
- `symbol_industry_profiles` keeps one row per symbol per effective date and adds a row only when the code or line changes; reruns skip symbols verified in the last 90 days (`--force` re-verifies all, `--symbols` limits scope).
- Read with `GET /market/business-lines`.

## Business-line metrics and FRED release history (research)
- `python -m app.macro_context.history` loads FRED history since 2006 for the ten macro drivers into `macro_series_history`, each value with `released_on`, the date it became public: ALFRED first releases where available (CPI, unemployment, weekly USD/KRW, WTI, HY spread), the series' median publication lag before ALFRED's first vintage, and the same US day for dense daily market series, whose close is public that evening (`release_basis` says which); readers use values released strictly before the Korean trading day. The ICE high-yield spread is limited to its last three years on FRED. About 20 FRED requests.
- `python -m app.market.business_line_index --start 2014-01-01` (stored bars cover the whole universe only from 2014) rebuilds `business_line_daily_metrics` from stored daily bars in one SQL pass (no provider calls): per business line, equal-weight return, same-universe market return, excess return, advancers ratio, turnover share. History uses the current classification (`classification_basis='current_profile'`), so delisted companies are missing from older years.
- Both are research inputs; no trading gate reads them.

## pykrx EOD backfill

From `apps/api` on this machine:

1. `python3.11 -m pip install -r requirements.txt`
2. `alembic upgrade head`
3. `python3.11 -m app.eod.pykrx_backfill refresh-universe`
4. `python3.11 -m app.eod.pykrx_backfill backfill --start-date 20260408 --end-date 20260408`

Useful limited-scope runs:

- One-symbol verification: `python3.11 -m app.eod.pykrx_backfill backfill --start-date 20260408 --end-date 20260408 --symbol 005930 --limit 1`
- API-triggered universe refresh: `curl -X POST http://127.0.0.1:8000/eod/pykrx/universe/refresh`
- API-triggered backfill: `curl -X POST "http://127.0.0.1:8000/eod/pykrx/backfill?start_date=20260408&end_date=20260408&stages=price_collection,technical_snapshots,action_summaries"`
- DART company snapshot smoke test: `curl "http://127.0.0.1:8000/disclosures/dart/company-snapshot?stock_code=005930"`
- DART fundamentals smoke test: `curl "http://127.0.0.1:8000/disclosures/dart/fundamentals?stock_code=005930&business_year=2025&report_code=11011&fs_div=CFS"`
- DART stored fundamentals history smoke test: `curl "http://127.0.0.1:8000/disclosures/dart/fundamentals/history?symbols=005930&symbols=000660&start_date=2024-01-01&end_date=2024-12-31"`
- DART fundamentals capture smoke test: `curl -X POST "http://127.0.0.1:8000/disclosures/dart/fundamentals/capture?limit=5"`
- DART fundamentals capture inspect smoke test: `curl "http://127.0.0.1:8000/disclosures/dart/fundamentals/capture/inspect?capture_status=failed"`
- DART current-universe backfill smoke test: `curl -X POST "http://127.0.0.1:8000/disclosures/dart/fundamentals/backfill/current-universe?symbol_limit=5&capture_limit=25"`
- DART daily incremental fundamentals smoke test: `curl -X POST "http://127.0.0.1:8000/disclosures/dart/fundamentals/daily/run-if-due?market_date=2026-04-14&symbol_limit=25&capture_limit=100"`
- DART daily incremental fundamentals inspect: `curl "http://127.0.0.1:8000/disclosures/dart/fundamentals/daily/inspect?market_date=2026-04-14"`
- DART current-universe backfill continuation CLI: `python3.11 -m app.dart.backfill_current_universe --symbol-limit 10 --symbol-offset 5 --capture-limit 200 --fs-div CFS`
- DART current-universe overnight runner: `python3.11 -m app.dart.backfill_current_universe_runner --start-offset 25 --batch-size 10 --capture-limit 200 --fs-div CFS --log-file var/log/dart-backfill-overnight.log`
- DART filing original document smoke test: `curl -OJ "http://127.0.0.1:8000/disclosures/dart/filings/document?rcept_no=20260407000001"`
- DART filing XBRL smoke test: `curl -OJ "http://127.0.0.1:8000/disclosures/dart/filings/xbrl?rcept_no=20260407000001&report_code=11011"`
- ECOS series smoke test: `curl "http://127.0.0.1:8000/macro/ecos/series?stat_code=722Y001&cycle=M&start_period=202401&end_period=202403&item_code_1=0101000"`
- API-triggered daily auto path: `curl -X POST "http://127.0.0.1:8000/eod/pykrx/daily/run-if-due?market_date=2026-04-03&force=true"`
- API-triggered PyKRX enrichment collect: `curl -X POST "http://127.0.0.1:8000/eod/pykrx/enrichment/collect?market_date=2026-04-21&markets=KOSPI,KOSDAQ&categories=sector_classification,investor_flow_symbol,short_selling,valuation_snapshot"`
- API-triggered PyKRX enrichment inspect: `curl "http://127.0.0.1:8000/eod/pykrx/enrichment?market_date=2026-04-21&markets=KOSPI&symbols=005930"`
- Stage catalog inspect path: `curl "http://127.0.0.1:8000/eod/pipeline/stages"`
- API-triggered explicit stage run: `curl -X POST "http://127.0.0.1:8000/eod/pipeline/run" -H "Content-Type: application/json" -d '{"market_date":"2026-04-03","stages":["price_collection","technical_snapshots","agent_feedback_summaries"],"symbols":["005930"]}'`
- API-triggered explicit stage run with signal-decider evaluation refresh: `curl -X POST "http://127.0.0.1:8000/eod/pipeline/run" -H "Content-Type: application/json" -d '{"market_date":"2026-04-30","stages":["price_collection","technical_snapshots","agent_feedback_summaries","signal_decider","signal_decider_evaluations"],"symbols":["005930"]}'`
- Preferred internal daily auto path: `python3.11 -m app.internal.ops eod-pykrx-daily-run-if-due --market-date 2026-04-03 --force`
- Internal PyKRX enrichment collect path: `python3.11 -m app.internal.ops eod-pykrx-enrichment-collect --market-date 2026-04-21 --markets KOSPI,KOSDAQ --categories sector_classification,investor_flow_symbol,short_selling,valuation_snapshot`
- Internal PyKRX enrichment inspect path: `python3.11 -m app.internal.ops eod-pykrx-enrichment-inspect --market-date 2026-04-21 --symbols 005930`
- Internal stage catalog path: `python3.11 -m app.internal.ops eod-pipeline-stages`
- Internal explicit stage run path: `python3.11 -m app.internal.ops eod-pipeline-run --market-date 2026-04-03 --stages price_collection,technical_snapshots --symbols 005930`
- Manual signal-decider evaluation refresh over the recent window: `python3.11 -m app.internal.ops agent-signal-decider-evaluations-compute --market-date 2026-04-30 --symbols 005930 --horizons 1,3,5,10`
- Manual signal-decider evaluation coverage repair over an explicit range: `python3.11 -m app.internal.ops agent-signal-decider-evaluations-repair --market-date-from 2026-04-01 --market-date-to 2026-04-30 --horizons 1,3,5,10 --primary-horizons 5`
- Manual technical snapshot rerun after EOD: `python3.11 -m app.eod.technical_snapshots --market-date 2026-04-07`
- Manual action summary rerun after EOD: `python3.11 -m app.eod.action_summaries --market-date 2026-04-07`
- Manual low-risk factor rerun from stored bars: `python3.11 -m app.internal.ops eod-low-risk-factors-compute --market-date 2026-04-23`
- Manual beta factor rerun from stored bars: `python3.11 -m app.internal.ops eod-beta-factors-compute --market-date 2026-04-23`
- Manual stored trending rank rebuild after EOD: `python3.11 -m app.internal.ops eod-trending-ranks-compute --market-date 2026-04-07`
- API-triggered technical snapshot rerun: `curl -X POST "http://127.0.0.1:8000/eod/technical-snapshots/compute?market_date=2026-04-07"`
- API-triggered action summary rerun: `curl -X POST "http://127.0.0.1:8000/eod/action-summaries/compute?market_date=2026-04-07"`
- API-triggered low-risk factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/low-risk-factors/compute?market_date=2026-04-23"`
- Persisted low-risk factor inspect: `curl "http://127.0.0.1:8000/eod/low-risk-factors?market_date=2026-04-23&symbol=005930"`
- API-triggered beta factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/beta-factors/compute?market_date=2026-04-23"`
- Persisted beta factor inspect: `curl "http://127.0.0.1:8000/eod/beta-factors?market_date=2026-04-23&symbol=005930"`
- Manual advanced value factor rerun: `python3.11 -m app.internal.ops eod-advanced-value-factors-compute --market-date 2026-04-24`
- API-triggered advanced value factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/advanced-value-factors/compute?market_date=2026-04-24"`
- Persisted advanced value factor inspect: `curl "http://127.0.0.1:8000/eod/advanced-value-factors?market_date=2026-04-24&symbol=005930"`
- Manual unified value factor rerun: `python3.11 -m app.internal.ops eod-unified-value-factors-compute --market-date 2026-04-24`
- API-triggered unified value factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/unified-value-factors/compute?market_date=2026-04-24"`
- Persisted unified value factor inspect: `curl "http://127.0.0.1:8000/eod/unified-value-factors?market_date=2026-04-24&symbol=005930"`
- Manual momentum factor rerun: `python3.11 -m app.internal.ops eod-momentum-factors-compute --market-date 2026-04-07`
- API-triggered momentum factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/momentum-factors/compute?market_date=2026-04-07"`
- Manual composite factor rerun: `python3.11 -m app.internal.ops eod-composite-factors-compute --market-date 2026-04-24`
- API-triggered composite factor rerun: `curl -X POST "http://127.0.0.1:8000/eod/composite-factors/compute?market_date=2026-04-24"`
- Persisted composite factor inspect: `curl "http://127.0.0.1:8000/eod/composite-factors?market_date=2026-04-24&symbol=005930"`
- KIS ranking signal-feature collection: `python3.11 -m app.internal.ops kis-daily-signal-features-collect --market-date 2026-04-14`
- KIS intraday execution-context snapshot collection: `python3.11 -m app.internal.ops kis-intraday-snapshots-collect --symbols 005930 --include-news true`
- KIS market-risk snapshot collection: `python3.11 -m app.internal.ops eod-market-risk-snapshots-collect --market-date 2026-04-14`
- API-triggered KIS intraday execution-context snapshot collection: `curl -X POST "http://127.0.0.1:8000/broker/kis/intraday-snapshots/collect?symbols=005930&max_news_items=5"`
- API-triggered KIS intraday execution-context snapshot inspect: `curl "http://127.0.0.1:8000/broker/kis/intraday-snapshots?symbols=005930&limit=5"`
- API-triggered KIS market-risk snapshot collection: `curl -X POST "http://127.0.0.1:8000/eod/market-risk-snapshots/collect?market_date=2026-04-14"`
- API-triggered KIS market-risk filter compute: `curl -X POST "http://127.0.0.1:8000/eod/market-risk-filters/compute?market_date=2026-04-14"`
- Recent derived-context backfill: `python3.11 -m app.internal.ops agent-derived-contexts-backfill-recent`
- API-triggered KIS ranking signal-feature collection: `curl -X POST "http://127.0.0.1:8000/eod/signal-features/collect?market_date=2026-04-14"`

Weekly-policy rebind safety check (Saturday only):

- Call `POST /agent-context/feedback/rebind/prepare` with `{"as_of_date":"YYYY-MM-DD","market":"KRX"}` after the Friday session is complete. Add the normal bearer header when `UPSTREAM_BEARER_TOKEN` is configured.
- Continue only for `status="ready"`, and submit the returned `retry_request` byte-for-field to `POST /agent-context/feedback/retry-cycles`. Do not reconstruct the summary cutoff, symbols, role scopes, artifact identity, authority proof, or idempotency key.
- `status="noop"` means the exact fully completed two-decider rebind already exists. `status="blocked"` is a safe stop; inspect `reason` and `guards` and do not override it with `force`.
- The prepare and retry paths never call Exec or an order endpoint. Weekly-bound retries are rejected during every current KRX `OPEN` state and are checked again inside the feedback/snapshot write transaction. A partial/failed run leaves the prior next-open plan blocked rather than exposing a partial replacement cohort.
- PREOPEN next-open refresh uses the same coordinator as an idempotent backstop for both Monday and midweek target sessions. If the bound artifact is missing or changes, the source/target dates are not adjacent KRX sessions, or the session opens during work, Core persists no new feedback/snapshot transaction and keeps the plan fail-closed.

Internal ops commands from `apps/api`:

- `python3.11 -m app.internal.ops market-status`
- `python3.11 -m app.internal.ops quotes-tracked`
- `python3.11 -m app.internal.ops scanner-tracked-symbols`
- `python3.11 -m app.internal.ops eod-status`
- `python3.11 -m app.internal.ops eod-pipeline-stages`
- `python3.11 -m app.internal.ops eod-pipeline-run --market-date 2026-04-08 --stages price_collection,technical_snapshots`
- `python3.11 -m app.internal.ops eod-master-refresh-if-due --force`
- `python3.11 -m app.internal.ops eod-pykrx-daily-run-if-due --market-date 2026-04-08 --force`
- `python3.11 -m app.internal.ops eod-pykrx-enrichment-collect --market-date 2026-04-21 --categories sector_classification,investor_flow_symbol,short_selling,valuation_snapshot`
- `python3.11 -m app.internal.ops eod-pykrx-enrichment-inspect --market-date 2026-04-21 --symbols 005930`
- `python3.11 -m app.internal.ops eod-trending-ranks-compute --market-date 2026-04-08`
- `python3.11 -m app.internal.ops eod-momentum-factors-compute --market-date 2026-04-08`
- `python3.11 -m app.internal.ops eod-piotroski-filter-collect --market-date 2026-04-08`
- `python3.11 -m app.internal.ops eod-market-risk-snapshots-collect --market-date 2026-04-14`
- `python3.11 -m app.internal.ops eod-market-risk-filters-compute --market-date 2026-04-14`
- `python3.11 -m app.internal.ops eod-low-risk-factors-compute --market-date 2026-04-23`
- `python3.11 -m app.internal.ops eod-beta-factors-compute --market-date 2026-04-23`
- `python3.11 -m app.internal.ops eod-advanced-value-factors-compute --market-date 2026-04-24`
- `python3.11 -m app.internal.ops eod-unified-value-factors-compute --market-date 2026-04-24`
- `python3.11 -m app.internal.ops eod-composite-factors-compute --market-date 2026-04-24`
- `python3.11 -m app.internal.ops trading-intraday-auto-sell-run-if-due --account-reference KIS:12345678-01 --symbol 005930 --force`
- `python3.11 -m app.internal.ops trading-next-open-execution-run-if-due --target-trade-date 2026-04-30 --dry-run true --force`
- `python3.11 -m app.internal.ops trading-signal-decider-slim-exec-payloads --dry-run true --target-trade-date 2026-05-22`
  The default submission budget is 24 KiB. If the mandatory proof exceeds that budget solely due to quantity replay, storage reserves only the extra bytes needed for the initial, current and pending revisions and the latest recovered watch retirement, up to 36 KiB of replay data and 60 KiB total. Optional diagnostics cannot use that reserve. An explicit `--max-payload-bytes` sets a hard total limit. Oversized mandatory evidence fails closed.
- `python3.11 -m app.internal.ops dart-fundamentals-daily-run-if-due --market-date 2026-04-14 --symbol-limit 250 --capture-limit 500`
- `.venv/bin/python -m app.internal.ops dart-audit-signals-backfill --market-date 2026-09-15 --limit 25 --after-event-id 0 --dry-run`
- `python3.11 -m app.internal.ops agent-feedback-retry-cycles --market-date 2026-04-14 --symbols 005930`
- `python3.11 -m app.internal.ops agent-feedback-data-gap-summary --market-date-from 2026-05-01 --market-date-to 2026-05-06 --persist-missing-categories true`
- `python3.11 -m app.internal.ops agent-feedback-data-gap-quality-report --market-date-from 2026-05-01 --market-date-to 2026-05-06 --agent-name technical-summarizer`
- `python3.11 -m app.internal.ops agent-signal-decider-evaluations-compute --market-date 2026-04-30 --horizons 1,3,5,10`
- `python3.11 -m app.internal.ops agent-signal-decider-evaluations-repair --market-date-from 2026-04-01 --market-date-to 2026-04-30 --horizons 1,3,5,10 --primary-horizons 5`
- `python3.11 -m app.internal.ops agent-signal-decider-execution-outcomes-backfill --market-date-from 2026-06-29 --market-date-to 2026-07-03`
- Historical audit only (no scheduler, plan, dispatch, sizing, or order authority): `python3.11 -m app.internal.ops agent-short-term-wait-conflict-replay --completed-weeks 4 --gate-mode downsize_probe --probe-quantity 3 --output-format markdown`. Its legacy alignment output must never be used to couple the independent signal-decider and short-term-decider execution lanes.
- `python3.11 -m app.internal.ops agent-signal-decider-calendar-refresh --market-date 2026-04-30 --lookback-days 30 --horizons 1,3,5,10 --primary-horizons 1,3,5,10`
- Offline decider rule replay before activation: `python3.11 -m app.internal.ops agent-decider-replay --market-date-from 2026-06-15 --market-date-to 2026-06-19 --agent-name short-term-decider --rule-config-json '{"rules":[{"name":"stale_watch_trigger_drift","predicates":[{"type":"trigger_price_drift","max_below_trigger_pct":0.03}]}]}' --fee-bps 10 --slippage-bps 5 --output-format markdown`
  - The replay command accepts `--rule-config-json` or `--rule-config-path`, optional `--symbols`, `--policy-versions`, `--horizon-days`, `--fee-bps`, and `--slippage-bps`.
  - Supported first-pass predicates include `trigger_price_drift`, `confidence`, `risk_flag`, `liquidity_bucket`, `factor_score_bucket`, `source_availability`, and generic `field` path checks.
  - Candidate predicates are evaluated only against persisted snapshot-time request/response/traceability/input-feature payloads. Realized outcomes are used only for baseline vs candidate P/L comparison.
  - Generated signal-decider gate candidates use only the canonical `signal_decider_rule_predicate_v1` root with exactly one non-empty `all` or `any` branch. They remain manual-only/inactive/ineligible until all explicit activation fields are approved. Live gate matching reconstructs factor, liquidity, price, and action-summary buckets from the persisted server request; model prose and response-only features cannot satisfy those predicates.
  - Policy activation uses the exact inputs in the candidate policy's stored `rule_bundle.replay_contract` and requires the complete JSON replay artifact in `replay_evidence`. Core recomputes only the candidate's base-policy snapshot cohort server-side; a manually edited result or different base policy/rule/symbol/window/horizon/cost is rejected.
  - Only `tighten_buy_gate` currently has an activation-safe replay. `relax_wait_gate` and `relax_reject_gate` remain fail-closed because the buy-only replay cannot yet price trades that the relaxed policy would add.
  - Regenerate legacy candidates whose rule bundle lacks `replay_contract`, `base_policy_version`, or the base-policy-only `policy_versions` cohort; activation intentionally rejects them.
- If reprocessing appends replacement `signal_decider_decision_snapshots` for an existing non-null `feedback_id`, rerun `agent-signal-decider-evaluations-repair` for the affected date range and then `agent-signal-decider-calendar-refresh`. Replay selects the latest such snapshot; null-feedback legacy snapshots remain independent.
- `python3.11 -m app.internal.ops kis-daily-signal-features-collect --market-date 2026-04-14`
- `python3.11 -m app.internal.ops kis-intraday-snapshots-collect --symbols 005930 --include-news true`
- `python3.11 -m app.internal.ops agent-derived-contexts-backfill-recent`
- `python3.11 -m app.internal.index_audit`

Performance audit note:

- Use `python3.11 -m app.internal.index_audit` when large-table reads suddenly slow down after storage moves, cache resets, or dataset growth.
- It reports the heaviest sequentially-read tables from `pg_stat_user_tables`, shows existing indexes, and prints simple index suggestions for common date-driven access patterns.
- Current known hot-path examples include `daily_price_bars`, `daily_technical_snapshots`, `daily_action_summaries`, and `dart_fundamentals_rows`.

Notes:

- Freshness summaries remain anchored to the representative same-date universe after a narrow retry. If the newest candidate run has fewer symbols than the stored same-date price-bar population, `/eod/freshness` selects a more complete same-date run by total or success count; a 1-symbol repair must not replace a 2,679-symbol daily summary.
- In `/eod/pipeline/status`, a child stage left `running` under a terminal official parent is normalized to `interrupted`, carries `details.orphaned_running_stage=true`, and is excluded from `running_stages`. PyKRX diagnostic category coverage and `decider_*` gate fields remain authoritative over stale official details, so a completed ready gate cannot reappear as waiting.
- These commands call repo services directly instead of looping back through `127.0.0.1:8000`, so they are safe when `UPSTREAM_BEARER_TOKEN` is enabled.
- If HTTP must remain for an internal localhost caller, use `app.internal.http_client.InternalAPIClient`, which automatically sends the configured bearer token.
- Historical PyKRX backfills support exactly one requested market date per call: `start_date` and `end_date` must match. Run an explicit date-by-date loop outside the service for a longer interval, and retain each response so failed dates can be retried independently.
- Historical runs always resolve membership for that requested date, even when `refresh_universe` is false. They do not use the current active table or KIS master as a fallback, and they abort before bar collection when any queried market is unavailable. This avoids current-universe leakage while date-by-date membership reconstruction remains unavailable.
- Historical runs accept only `price_collection`, `technical_snapshots`, and `action_summaries`. Current-only ranking, KIS signal/market-risk, and downstream decider/follow-up stages are rejected before provider I/O. Metadata uses `membership_basis=end_date_snapshot`; a global `limit` may intentionally leave later markets as `not_queried_due_to_limit`, which is not a source failure.
- An automatic or operator-triggered daily recovery for a prior KRX session is promoted to point-in-time recovery even though it still uses `daily_auto` orchestration. It requires an exact-date PyKRX membership proof whose outer date/source/basis and inner market digests all match the recovered date. Price and PyKRX enrichment writes may create historical identity references but must not reactivate, rename, or reclassify the current symbol master. Current-only master/universe, KIS ranking, DART refresh, news/macro, and intraday stages become auditable terminal safe-skips. KIS market-risk snapshot/filter stages have one bounded exception: during a trading day's `PREOPEN`, the immediately previous KRX session may be recollected and persisted before the open; older dates and every prior-date request from `OPEN` onward remain safe-skipped. Stored-price/technical/action/trending inputs, Piotroski, and factor stages may run only with date-bounded inputs; Piotroski fundamentals, audit, and dilution evidence uses disclosure receipt dates on or before the recovered market date and records the selected provenance.
- An automatic **price retry** for a prior session skips the current KIS risk feed even during pre-open. Quote2 has no requested session parameter and can already describe the next session. Retain existing dated snapshots and filter results. The skip records no new evidence and does not establish the presence of missing records. The initial daily collection and separately requested risk recovery keep their existing admission rules.
- If a prior-date retry cannot prove exact-date membership, it records a durable bounded failed attempt instead of returning an untracked no-op. That makes the five-attempt budget converge and prevents one unverifiable date from starving every newer session forever.
- Daily/current PyKRX runs may refresh the active listed universe and use the current KIS master fallback. Historical bar persistence can register previously unknown symbols as inactive for foreign-key integrity, but it does not reactivate or overwrite the current symbol state.
- Automatic daily ingestion uses the same PyKRX universe/backfill persistence path, but only for the resolved market date and only once per day unless forced or retrying a partial/failed run. During PREOPEN, Core only considers the previous session. If that session has no collected EOD, the canonical daily admission creates its own EOD and pipeline lineage. A manual, empty, or incomplete collection cannot stand in for a completed automatic daily run. Historical recovery is eligible again in a later session, and later manual rows do not hide its lineage. The scheduler carries both `trade_date` and the selected `eod_run_id` into the advisory lock. If that exact automatic row is missing or superseded by a newer automatic row, recovery returns `recovery_target_invalid_or_superseded` and does not fall through to a manual, historical, generic-latest, or fresh collection run. Price retries are capped at five automatic runs per trade date and retry only the symbols that still lack an exact-date bar. A capped row left `running` is still selected so stale-run reconciliation can finish; once the price budget is genuinely exhausted, the selector advances to a newer recoverable date instead of selecting a date the runtime can no longer progress.
- Price collection completion does not hide a failed downstream stage. On the next automatic check, Core reads the exact linked EOD and official daily-pipeline lineage and resumes from the first eligible incomplete numeric stage without re-running price collection. If price failures and downstream gaps coexist, the durable `downstream_retry_symbols` scope is inherited across retries, validated against the exact-date membership proof, and resumed first without symbols that lack a same-day price bar. For scope diagnosis, let `M` be the admitted exact-date membership and `P` the persisted exact-date price symbols: `M - P` remains retry debt, `P - M` is recorded as unexpected and excluded from downstream work, and only the verified admitted scope in `M ∩ P` may proceed. An orphan's durable downstream scope must also be contained in the exact-date membership and global exact-date bar set before any repair runs. The link must agree across `eod_collection_run_id`, `reused_eod_collection_run_id`, and stage source-run IDs; ambiguous or conflicting links fail closed. Startup reconciliation preserves failed, unattempted, and downstream scopes, and an interrupted/orphan parent converges only after every persisted resolved stage has a terminal satisfied outcome. Follow-up-only attempts use a five-minute minimum interval and a five-attempt cap per exact EOD lineage; inspect the returned `reason` and `followup_recovery` fields when a run is waiting or exhausted.
- Signal-feature recovery advances the decision-usable subset and leaves only unusable symbols as retry debt. Inspect `quality_status`, `complete_stock_codes`, `degraded_stock_codes`, `semantic_ready_count`, `semantic_retry_count`, and `quality_reason_counts`. A row is usable only with same-date freshness/provenance plus consistent direct sources or a numeric owned-market fallback; a placeholder, status-only factor fallback, unavailable zero-price quote, or quote without same-market-date proof is not usable. Stale, future-dated, and undated quote snapshots are removed before publication even when another direct signal keeps the row usable. Aggregate row counts without exact membership never self-authorize the stage. Factor null-score rows are visible degraded supporting context, not silent success and not a reason to discard scored symbols.
- For external-news collection diagnostics, compare symbol units with symbol units: `collected_symbol_count` is the success counter, `recent_news_symbol_count` is only its freshness subset, and inserted article counts are a different unit. Do not infer collection failure from a legitimate zero-recent-news value.
- An explicit signal-decider-only recovery must carry the exact completed summary child run, persisted `feedback_scope_mode`, financial-statement division, knowledge cutoff, and the symbol intersection actually completed by every summarizer from the parent pipeline or linked EOD stage progress. It never falls back to a generic latest summary when that proof is missing or conflicting. Decider child dispatch and its pre/post-dispatch generation revalidation resolve reused upstream summaries from that completed parent's immutable feedback ID/run/receipt evidence; a later failure tombstone from an abandoned sibling cannot hide the proven summary, while mismatched or incomplete evidence remains blocked. The normal five-attempt cap remains unchanged; only an exact zero-work `summary_run_missing` block produced by the retired BROAD lookup against a proven FAST summary may use one additional contract-repair attempt, reported as `followup_recovery.cutoff_contract_repair=true`. An interrupted zero-work repair atomically revalidates and locks the same summary source, then reclaims the same sixth pipeline row once; it does not create a seventh run or rebuild historical membership. Fundamental reuse fingerprints use the same canonical DART snapshot selection as dispatch, so a repaired upstream summary can make its dependent decider retry eligible without bypassing dependency readiness.
- Daily-pipeline admission permits only one active run per `market_date`, even when a new request names a non-overlapping suffix. A stale timestamp alone does not authorize a second worker; only startup reconciliation or a new automatic worker holding the same provider advisory fence may interrupt a stale, exact automatic lineage. Long factor calls maintain short isolated run/stage heartbeats and persist each factor transition as it occurs. Feedback or signal-decider suffix recovery is rejected before a run row is created unless omitted same-date structural prerequisites are ready; prerequisites scheduled earlier in the same recovery are rechecked immediately before feedback. `bypass_prerequisite_gate` does not override these requirements. If persisted timestamps show factors, signal features, or optional context completed after feedback began, recovery restarts the affected suffix and forces feedback recomputation instead of reusing the stale artifact.
- A historical feedback rearm record identifies both the original parent feedback run ID and its point-in-time knowledge cutoff. Reuse is accepted only from successful children linked to that exact parent; newer interrupted or abandoned retry lineages cannot shadow the proven parent or expand a one-symbol retry back to the full feedback universe. Missing or mismatched source identity fails closed before dispatch.
- OpenClaw feedback preflight fails closed when the gateway cannot be reached. Synchronous `/v1/responses` model requests use process-wide, per-gateway completion single-flight: one request runs at a time and the next starts immediately after the prior response is classified. The legacy asynchronous `sessions_spawn` helper is excluded because acceptance is not child completion. `OPENCLAW_AGENT_MIN_DISPATCH_INTERVAL_SECONDS` is an optional extra start-to-start delay and defaults to `0`; do not raise it to hide provider failures. A connection-level gateway outage or provider HTTP 429/rate-limit failure opens a circuit before the single-flight lease is released, so queued clients re-check the shared state and do not issue another POST. A transport outage allows exactly one probe from the next independent run. A provider 429 blocks every run until its valid `Retry-After` deadline, or `OPENCLAW_AGENT_RATE_LIMIT_FALLBACK_COOLDOWN_SECONDS` (default 900 seconds) when the header is absent or invalid; after that deadline exactly one probe is admitted. The deadline is persisted through the feedback retry marker, and the automatic daily recovery waits without consuming another recovery attempt before resuming the exact parent scope. Item-scoped model or response failures do not open this circuit.
- Treat computed `ready_count`/`unready_count` together with post-write `persisted_ready_count`/`persisted_unready_count` as the factor-stage completion contract. For a non-empty requested or matched scope, zero persisted-ready rows with full persisted-unready coverage is blocking even when more than 99% of rows were written; do not manually mark that stage complete from row counts. An explicit `next_open_execution_plan` request resolves `signal_decider` first unless it is a persisted-boundary resume. Factor history reads use an indexed per-symbol `LATERAL ... LIMIT` lookback, and factor, Piotroski, and market-risk result persistence uses bounded batches with single-row fallback, so operators should investigate provider latency or missing inputs before increasing database connection pools.
- The automatic pykrx daily ingestion path now also persists `daily_price_contexts`, `daily_pykrx_enrichment_rows`, `daily_technical_snapshots`, `daily_action_summaries`, and day-based `daily_trending_ranks` after the day bar write completes.
- From 2026-09-14 KOSPI and KOSDAQ use one exact-date KRX market frame per market. On the current KST date Core also checks the close against the capitalization frame and listed shares. A missing or conflicting market row cannot fall back to the per-symbol evening chart. An unresolved symbol remains explicit retry debt; prior-session or fabricated prices never enter its decider input. Symbol-level stages only receive symbols whose price collection succeeded for that run. A symbol without a fresh bar remains in `price_retry_symbols`; price contexts, technical snapshots, and action summaries report it under `causally_skipped_symbols` instead of manufacturing stale inputs or duplicating the same upstream failure as downstream errors.
- On a locked full-market price retry, Core recomputes market breadth from the dated peer bars. Only missing or invalid exchange counts and larger denominators are published. A missing exchange in the new calculation, a collection error or a short write leaves the retry partial. A symbol retry does not fetch or replace market-wide investor flows. When the last price retry was narrow, scoped feedback may use a later completed enrichment stage from the same price run. Look for `requested_scope_coverage.evidence_source=followup_scope_proof`. The stage must prove every requested symbol, pass category checks and exclude any outstanding retry or terminal symbols. This read path does not start agents.
- PyKRX enrichment reports provider errors separately from final data gaps. A category is `recovered` when fallback or an earlier same-date write leaves full expected coverage. Only `blocking_failed_categories` keep the stage partial and enter retry scope; optional gaps and required-category gaps whose own gate is ready remain under `tolerated_failed_categories`. Inspect those fields together with `provider_error_categories`, `recovered_categories`, and raw `unresolved_categories` when diagnosing a run.
- Exec/decider readiness requires `sector_classification`, `investor_flow_symbol`, and `short_selling` at 99% expected coverage, plus direct same-day `valuation_snapshot` rows at 95% of the fresh PyKRX KOSPI/KOSDAQ stock universe. A valuation row must have positive market cap and at least one valuation metric. Inspect `warning_categories`, `complete_present_rows`, `missing_component_rows`, and `completeness_status` as well as the gate result; missing short-balance components can be a visible warning even when decision-usable short-volume coverage passes.
- DART capture retries a consolidated-statement `[013]` response as `OFS`, rejects all non-`000` or empty-success payloads before replacing snapshots, and isolates disclosure-sync failures per corporation. A real annual filing writes either its parsed audit opinion or a versioned, event-bound authoritative-absence proof before its financial snapshot and is marked captured only after both succeed; ambiguous, missing, or unparseable audit evidence leaves the event retryable. Authoritative absence is terminal collection evidence, not a clean opinion, so Piotroski keeps it fail-closed. Piotroski reads captured-event snapshots and only audit evidence with the same `rcept_no`, preventing an older clean opinion from masking a newer unknown filing. Three consecutive systemic transport/provider failures trip a circuit breaker and report the remaining corporations as unattempted instead of serially waiting through a global outage; corporation-specific lookup failures remain isolated and do not trip it. A partial/failed sync must remain partial/failed in daily refresh and manual backfill; an incomplete manual batch keeps its current resume offset. Normal backfill applies `capture_limit` and reports remaining retryable events as partial work. Explicit `force=true` recaptures the full selected symbol/date scope without truncating it by `capture_limit`, because a limited forced query has no durable event cursor and could otherwise repeat the same newest events while falsely reporting completion; bound forced work with `symbol_limit` instead. With initial backfill disabled, no-fundamentals symbols are sampled by a deterministic rotating probe bounded by `DART_FUNDAMENTALS_DAILY_MISSING_SYMBOL_PROBE_LIMIT` instead of scanning the whole universe every day.
- Legacy annual snapshots stored as CFS `[013]` before the OFS fallback existed are excluded from strategy inputs and must not be recovered with broad `force=true`. Use `python3.11 -m app.dart.repair_legacy_cfs_no_data --symbols <exact_csv> --start-date <date> --end-date <date>` first. Review the emitted latest-snapshot-only candidate manifest, then repeat with `--apply --expected-stock-code-manifest-sha256 <sha> --expected-candidate-manifest-sha256 <sha>`. Apply reselects the same event IDs, aborts on either hash or identity drift, records `legacy_cfs_013_to_ofs_v1`, and leaves dual CFS/OFS `[013]` proofs terminal while retaining transient/audit failures as explicit retry debt.
- Legacy captured annual fundamentals that predate the audit-opinion gate can be repaired without rerunning fundamentals or any agent stage. Run each KRX date independently and dry-run first, then repeat with explicit `--apply`. The command uses that date's `daily_price_bars` universe and the same point-in-time annual selection as Piotroski: receipt date on or before the market date, captured successful `11011` CFS/OFS snapshots, the latest correction per symbol/year with CFS preferred for the same filing, and the latest available business year. An existing audit row only suppresses its exact selected `rcept_no`. For forward paging, continue from `next_forward_after_event_id` while `forward_scan_has_more=true`; after the forward scan, rerun from cursor zero until `next_after_event_id=0` and `retry_event_ids` is empty. `unattempted_event_ids` are separate circuit-breaker work. Apply-side `partial` and `completed_with_gaps` results deliberately exit with code 2. Pages are capped at 100 events and each filing is bounded by `DART_FUNDAMENTALS_EVENT_TIMEOUT_SECONDS`.
- Price basis for scheduled and explicit daily runs is recorded as `krx_regular_ohlc_all_trades_v1`. Range imports use the same whole candle for these dates. Keep zero turnover and the originating volume under `turnover_unpaired_by_date` when the published all-trades total falls outside the regular range. Investigate `regular_close_mismatch` and `unverified_valuation_close` from the daily integrity check before relying on derived prices.
- `app.eod.data_gap_fill` (spec: `docs/DATA_GAP_FILL.md`) finds gaps in the last N finalized sessions and, with `--apply`, fills only the safe ones: missing signal-feature rows, a stale or missing participation context, and missing turnover for unchanged volume. Price rewrites (`provisional_bars`, `missing_bars`) are report-only. `python -m app.eod.data_gap_fill [--lookback N]` is a read-only report; add `--apply` to repair. The background runner calls it in an isolated worker on confirmed CLOSED trading days from 16:00 to 18:00 KST when `DATA_GAP_FILL_ENABLED=true` and repairs when `DATA_GAP_FILL_APPLY=true` (both default to true since 2026-11-08; set apply to false for report-only); every fixer takes the existing writer fence and a blocked fence is retried later. Read `data gap fill:` log lines to see what it found.
- `python -m app.analytics.signal_lab [--start 2026-04-14] [--horizons 1,5,10] [--k 5] [--cost-bps 51]` is a read-only evaluation of every ranking signal (deterministic factors, stored factor tables, agent confidence/conviction/expected-return claims) against next-open-to-horizon-close returns, with Newey-West t, a volatility-controlled partial IC, a multiplicity-adjusted verdict, a seeded placebo, a top-k simulation with costs, and an agent decision scoreboard. It writes `var/alpha-lab/report-*.{md,json}` and never touches the database or orders. See `docs/SIGNAL_EVALUATION_LAB.md`.
- Deterministic repair tools use only `.venv/bin/python` and default to dry-run: `app.eod.missing_bar_repair` for one exact KRX date, `app.eod.symbol_history_repair` for at most ten explicit symbols and 450 calendar days, `app.eod.turnover_repair` for paired volume/turnover correction, and `app.eod.exact_factor_repair` for the nine stored-data factor stages. `app.eod.turnover_repair` blocks a whole date by default if any expected bar is missing or unverifiable; add `--partial-verified` (explicit, dry-run first) to still write only the rows that individually pass every check (exact-date provider OHLC equals the stored OHLC, provider liquidity is valid, and volume/turnover do not decrease) while reporting the rest as `unverified_symbol_count` and `partial_skipped_reasons`. Provider-membership mismatches and active stored rows outside the provider membership still block the date. Partial results use the statuses `ready_partial` / `completed_partial`. Back up and verify PostgreSQL before `--apply`. Stop Core and drain all other factor writers until exact-factor repair finishes; direct compute endpoints do not share its repair lock. Exact-factor apply must pin the reviewed dry-run's `exact_provider_membership_count` and `membership_sha256`; use `--expected-provider-membership-count`, `--expected-membership-sha256`, and only then optional `--prune-stale`. For a reviewed multi-date factor manifest, `app.eod.exact_signal_feature_repair` rebuilds only its exact signal-feature members from stored dependencies, verifies every write, and prunes reviewed outside rows only afterward; its dedicated checkpoint and the normalized manifest SHA are mandatory for apply and resume. These paths never regenerate agent feedback or run current KIS, news, macro, decider, plan, order, or execution stages. Repair rows deliberately use `eod_run_id=NULL`; validate by market date rather than rewriting the historical failed-run record.
- `app.eod.stored_signal_feature_backfill` fills signal-feature rows that were never written for a finalized KRX date (the exact repair above only refreshes existing rows for dates in a pending price-bar batch). Run from `apps/api` with `.venv/bin/python -m app.eod.stored_signal_feature_backfill --market-date YYYY-MM-DD` (repeatable); it defaults to dry-run and reports how many bar-holding symbols lack a row. Add `--compare-date <fully collected date>` first: it rebuilds that day in memory and diffs the deterministic fallback content against the rows the live collection stored, which is the fidelity check. `--apply` writes only the missing symbols under the derived-stage writer fence and never touches or prunes existing rows. Backfilled rows are `fallback_only` (no KIS ranking evidence, no quote snapshot, because today's quote cache is not history) and carry `collection.repair_mode = stored_owned_fallback_missing_row_backfill`. Afterwards run the participation-context backfill for the same dates.
- The same automatic daily path now also collects `daily_market_risk_snapshots` from KIS `inquire-price-2`, then computes `daily_market_risk_filter_results` from those stored snapshots for the successfully stored symbol universe. Per-symbol KIS failures are reported as partial errors and do not abort the rest of the daily run.
- KIS ranking signal-feature collection is a separate ops path because it calls KIS ranking endpoints (`volume-power`, `overtime-volume`, and `overtime-fluctuation`) rather than pykrx bars.
- The KIS ranking signal-feature collection path also rebuilds `daily_market_participation_contexts` from the stored `daily_signal_features` rows for that market date.
- KIS volume-power is queried per market (KOSPI `0001`, KOSDAQ `1001`) for common stock (`div_cls_code=1`) with a 100,000-share volume floor, then merged and re-ranked by strength. The unfiltered query returned only ETN/ETF/bond rows with the `999.99` placeholder, so it never produced a valid row.
- KIS after-hours rankings (`overtime-volume`, `overtime-fluctuation`) only carry values around the 16:00–18:00 KST after-hours session; after the 20:10 finality floor KIS returns zero volume and an empty fluctuation list. The background runner therefore starts one read-only snapshot as a background task on trading days between 17:45 and 18:30 KST (`kis_overtime_ranking_capture_if_due`, never awaited by the tick; retried at most every 5 minutes until both sources have usable rows; each source is kept separately and replaced only by a snapshot with more usable rows for that source) and stores it under `apps/api/var/kis-overtime-captures/<market_date>.json` (override with `KIS_OVERTIME_CAPTURE_DIR`). The nightly signal-feature collection uses that same-day capture (`collection.<source>.origin=after_hours_capture`) and falls back to a live call only when no usable capture exists.
- A past-date operator run (`eod-pipeline-run` for an earlier market date) records current-only stages as a canonical point-in-time safe-skip. Status reads ignore such a skip — and any stage an operator run (trigger not `auto_*`/`monitor_stale_continuation`, e.g. `internal_ops_cli`, `manual_*`) left `blocked` or `skipped` — when an earlier record for the same stage and date exists, so the skip no longer replaces real evidence or blocks that date's agent prerequisite gate. Without `--symbols`, `technical_snapshots` validates against the universe the price-context rebuild itself selected. When the latest run carries no per-symbol enrichment outcome manifest at all (past-date operator reruns), the symbol-scoped enrichment gate uses the stored rows for exactly the requested symbols; a manifest that exists always decides, so a symbol it marks as retry debt stays blocked.
- Decider evaluations (`signal_decider_evaluations`) stay out of the execution-critical chain and out of the background runner (explicit maintenance, #685). `python -m app.agent_context.evaluation_refresh` refreshes them once per latest KRX session (trading days after 22:30 KST, any time on weekends/holidays; markers in `apps/api/var/decider-evaluation-refresh/`). Run `scripts/install_decider_evaluation_refresh_launchd.sh` after deploying to replace any older local-time schedule with a timezone-independent 30-minute check. The evaluation gate requires only `technical_snapshots`, because grading reads decision snapshots and later price bars.
- The same maintenance job independently archives a watch audit in `apps/api/var/decider-evaluation-refresh/watch-audit/YYYY-MM-DD.json` (or under the configured marker directory). Read `report.items` for the latest WAIT per symbol and role, persisted plan and Exec observation evidence, and stored decider failures from the prior 14 calendar days. Each file is a point-in-time report, so later changes to source rows do not rewrite prior session files.
- The audit uses stored regular-session daily bars and reports gross KRW P/L per share before costs. A WAIT uses its saved trigger, chase cap, target and stop, with a close exit if neither level is hit and a conservative stop-first assumption when both are touched. A gap above the chase cap is modeled as no entry. A failed decision with no saved levels gets a separately labeled open-to-close benchmark. If the decision or failure was recorded after the intended open, the audit flags that intraday path as unobservable and uses the first full session after the evidence was available. Missing bars or levels stay unpriced. The file reports recorded Exec observations, and a missing observation does not establish that monitoring never occurred.
- `python3.11 -m app.internal.ops agent-derived-contexts-backfill-recent` is the repo-owned bootstrap path for the new derived-context tables. It backfills the recent seven trading days ending yesterday from existing stored `daily_price_bars` and `daily_signal_features`, and it skips participation dates that do not yet have stored signal-feature rows.
- Duplicate bar writes are harmless because `daily_price_bars` upserts on `(symbol_id, trade_date)`, and the scheduler checks `eod_collection_runs` plus a Postgres advisory lock before starting.
- When PyKRX market-wide universe endpoints are empty, only current/daily runs may fall back to the existing KIS master universe. Historical backfills fail closed instead.
- Historical bars use pykrx's default adjusted OHLCV series because long-range `adjusted=False` calls returned empty data during local verification.
- `--limit` runs do not deactivate missing symbols in the DB, so they are safe for small smoke tests.
- The historical PyKRX backfill writes inactive symbol identity rows when needed for foreign-key integrity, plus `daily_price_bars`, `eod_collection_runs`, `daily_price_contexts`, `daily_technical_snapshots`, and `daily_action_summaries`; it does not replace current active-universe membership or write current-only trending ranks.

Local overrides:

- Set `EOD_AUTO_PYKRX_ENABLED=false` in `apps/api/.env` to disable the recurring scheduler.
- Automatic collection defaults to `EOD_AUTO_PYKRX_MARKETS=KOSPI,KOSDAQ`. Add `KONEX` only after verifying that the provider returns a complete KONEX universe for the target session; an incomplete requested market fails closed instead of silently shrinking the universe.
- An incomplete-universe preflight failure enters exponential backoff for the same market date and exact market configuration (30, 60, 120, then at most 240 minutes). This prevents one-minute retry storms while still allowing same-day recovery when the provider feed returns. A successful run, the next market date, or a changed `EOD_AUTO_PYKRX_MARKETS` value clears the backoff.
- Tune `EOD_AUTO_PYKRX_AFTER_CLOSE_MINUTES`, `EOD_AUTO_PYKRX_POLL_SECONDS`, `EOD_AUTO_PYKRX_MARKETS`, `EOD_AUTO_PYKRX_REFRESH_UNIVERSE`, `EOD_AUTO_PYKRX_STALE_RUN_MINUTES`, and `EOD_PYKRX_REQUEST_TIMEOUT_SECONDS` in `apps/api/.env`, then restart the API.
- Tune `DART_FUNDAMENTALS_DAILY_MISSING_SYMBOL_PROBE_LIMIT` to bound the rotating daily check of active symbols that still have no stored fundamentals (`0` disables that probe; default `500`, the maximum, so every no-fundamentals symbol — about 140 on 2026-11-06 — is checked daily; a lower limit leaves a rotating handful as retry debt and keeps the DART stage partial). This does not enable the separate full initial-backfill path.
- Tune `DART_FUNDAMENTALS_DAILY_STALE_DRAIN_LIMIT` (default `100`, max `500`, `0` restores the old behavior) to bound how many symbols whose last resolved receipt is older than `DART_FUNDAMENTALS_DAILY_INCREMENTAL_LOOKBACK_DAYS` are re-checked per daily run. Before this, such a symbol was reported as `stale_incremental_backfill_deferred` every day and only a manual backfill could recover it, so one missed stretch (an outage, a quota day) permanently shrank the DART-dependent factor cohort. Drained symbols are checked from their real gap start (not the lookback floor) and chosen by the same deterministic rotation as the missing-symbol probe, so every stale symbol is revisited within `ceil(candidates / limit)` days even if some never gain a newer filing. The run metadata records `bounded_stale_drain_limit`, `bounded_stale_drain_candidate_count` and `bounded_stale_drain_sample`.
- Use `SIGNAL_DECIDER_NEXT_OPEN_ENABLED`, `SIGNAL_DECIDER_NEXT_OPEN_DRY_RUN`, `SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS`, `SIGNAL_DECIDER_NEXT_OPEN_MIN_CONFIDENCE_SCORE_10`, `SIGNAL_DECIDER_NEXT_OPEN_MIN_EXPECTED_RETURN_PCT`, `SIGNAL_DECIDER_NEXT_OPEN_MIN_REWARD_RISK_RATIO`, and the `SIGNAL_DECIDER_NEXT_OPEN_REQUIRE_*` / `...BLOCK_ON_*` guardrails in `apps/api/.env`, then restart the API. There is no cross-decider conflict-gate setting: each decider lane supplies its own immutable authority while shared portfolio and runtime safety gates remain authoritative.
- Use `SIGNAL_DECIDER_EXEC_INTEGRATION_MODE=disabled|observe|dispatch`, `SIGNAL_DECIDER_EXEC_BASE_URL`, optional `SIGNAL_DECIDER_EXEC_BEARER_TOKEN`, `SIGNAL_DECIDER_EXEC_RUNTIME_MODE`, and `SIGNAL_DECIDER_EXEC_REQUEST_TIMEOUT_SECONDS` in `apps/api/.env` to control the core-to-exec integration lane, then restart the API.
- In `dispatch` mode, eligible `signal-decider` next-open buys plus actionable signal-decider trigger watches and `short-term-decider` watcher candidates with `confidence_score_10 >= 6.0` are handed to Exec for account-aware sizing at/after 08:00 KST. Core sends budget/reference/trigger/chase/target/stop/confidence/risk context and never grants executable fixed sizing. Cross-agent WAIT conflict cannot block or resize either live lane; only shared aggregate exposure, quality, pause, market-authority, portfolio, and kill-switch gates may do so. Accepted rows remain delegated unless Exec returns a positive agent-approved quantity.
- The KRX next-open loader requires an explicit domestic market claim (`KRX`, `KOSPI`, `KOSDAQ`, or `KONEX`) in the persisted symbol context. Missing, US, unknown, or contradictory market claims are skipped rather than defaulted to KRX.
- Use `GET /eod/status` to inspect the scheduler state and last result.

## Daily data coverage audit

Each daily stage reports its coverage against *its own* requested scope, so a derived table can hold a small fraction of the day's universe while every stage looks complete (on 2026-11-04 the factor tables held 82 rows for 2,769 price bars while the stages read 82/82). The audit compares every daily table's row count with the day's stored price bars. It is read-only (`SET TRANSACTION READ ONLY`) and changes no pipeline behavior.

From `apps/api`:

```bash
python -m app.internal.daily_coverage_audit --last 5
python -m app.internal.daily_coverage_audit --market-date 2026-11-04 --format json
python -m app.internal.daily_coverage_audit --last 10 --min-ratio 0.95
```

- Each audited date prints the price-bar count and every table's rows, ratio, and status. A table is `low` below `--min-ratio` (default `0.90`), `empty` at zero rows, and a day without price bars is `degraded` (`no_baseline`) rather than silently ok. Tables flagged `low`/`empty` are marked `<--`.
- Exit code `0` means every audited day is ok; `3` means at least one day or table is degraded (`2` is argparse usage errors). That makes it usable from a scheduler or a post-pipeline check.
- The default `0.90` tolerates the roughly 5% of symbols that legitimately have no factors (preferred shares, SPACs, very recent listings). Raise it if you want to see those too.
- Audited tables: price bars, technical snapshots, price contexts, action summaries, market-risk snapshots/filter results, Piotroski, the eight factor tables, and signal features.

The background runner also runs this audit for the latest trading day at most once an hour while no daily pipeline is active and the market is not in the CLOSED window. The result is in `background_runner.snapshot()['daily_coverage']` (status, price-bar count, problem tables with rows and status) and one WARNING is logged when the set of incomplete tables changes. Set `DAILY_COVERAGE_AUDIT_ENABLED=false` to turn the runner step off; the CLI always works.

The audit only reports. To fill a hole, recompute the affected stage for that date, for example `python -m app.internal.ops eod-momentum-factors-compute --market-date YYYY-MM-DD`; the other factor stages have matching `eod-<name>-factors-compute` commands (see "pykrx EOD backfill"). That writes to the database, so review the dates the audit lists first.

## Post-pipeline input integrity

Run independently after the scheduled close and any explicit recovery for
the previous KRX session. Choose the date from the exchange calendar so
an entirely missing publication does not shift the check to a different day.
Use the Core apps/api environment and keep the output private.

```sh
umask 077
DB_AUTO_UPGRADE=false python -B -m app.internal.daily_input_integrity --market-date 2026-12-14
```

Exit 0 means the checked invariants passed, 3 requests investigation,
4 means the pipeline is still running or changed during inspection and
1 indicates an audit error. Do not treat a terminal partial run as pending.
Use the latest meaningful stage history across both scheduler and recovery
runs. Inspect retry debt and source health for flagged stages. An empty
provider response with explicit terminal evidence and a valid numeric zero
are separate from a missing publication or a provider failure.

Compare exact published symbol sets where available and check candle
geometry, price, volume, turnover and fallback evidence. Compare the three
summary roles with each decider's own frozen request, referenced feedback,
score availability, forecast lineage and response contract. A partially
covered factor with no finite score stays partial. The report includes
role/symbol keys to narrow investigation. It cannot determine whether a
free-text summary conveyed every important fact or a model used a field.
Review representative examples and investigate unexplained changes in
distributions against prior sessions. Check the original universe for any
omissions outside the persisted manifests.

The command uses stored evidence only and does not dispatch, call a market
provider, infer, change any plan or repair stored bars. Reproduce confirmed
defects on the smallest affected date, symbol, role and stage. Keep existing
valid model feedback, historical decisions and live order authority intact.
See [TimesFM evidence](docs/TIMESFM3_INTEGRATION.md) for the supported
historical close correction. If the historical proof query fails, forecasts
using that PyKRX session can be unavailable. Verify database access before
classifying that condition as a price defect.

## Daily candle admission and historical inputs

Reject malformed daily OHLCV before publication. Both scheduled and
explicit daily runs can use the exact-session market frame once per
market if the direct candle fails. Only unresolved symbols remain in
price retry debt. A multi-date write is atomic for one symbol. Silently
skipping a broken date would make a partial history look complete.
Use the symbol and date in the rejection to target the retry. Missing
KIS chart fields must not be coerced into zero values.
A zero-volume suspension with a positive reference
close and zero open, high, low and turnover is valid. Positive volume
with zero turnover can wait for enrichment but cannot rank as zero
liquidity. Keep the provider and collection trigger accurate during
manual repair. Never estimate a provider cash value from price times
volume or accept positional fields without checking their names.

For both daily price paths, keep the per-symbol prices and volume.
Use the candle's own positive cash total when it falls within low × volume
through high × volume, inclusive. A market-wide amount can fill a gap
only for the same symbol, date and volume within those bounds. If that
check fails, the missing amount stays zero. Two complete, valid frames
with different traded volumes are recorded in `turnover_unpaired_by_date`
under the date, symbol and canonical volume. This evidence prevents
price retries and repeated gap fills for that mismatch. Invalid or absent
market data still enters `turnover_invalid_symbols`. A suspended bar
keeps its normal zero. The daily input audit flags
out-of-range stored amounts as `turnover_outside_daily_range`. These
checks establish numerical compatibility only. They cannot detect every
difference between sessions or restore the original trades.

The separate paired repair also bounds the proposed cash total using
the proposed volume after verifying the stored prices. Automatic gap
fill can only add a missing amount to an active, traded bar when both
OHLC and volume match. For manual paired corrections, use the existing
dry run and exact evidence requirements before considering a correction.
Indicator reads also check the range on historical bars. An incompatible
amount becomes unknown for derived calculations and invalidates any
20-session liquidity window containing it. Keep the price, volume and
position of that session in the window. Raw history remains unchanged.

Migration `20261215_0092` enforces OHLCV shape on new PostgreSQL rows
and price or lineage changes, including direct SQL. It rejects a
`manual_naver_recovery` bar labelled `pykrx`. It leaves existing rows
and their unrelated metadata alone. Apply using the normal Alembic
upgrade procedure. Downgrading to `20261124_0091` removes the guard
only. Check imports and schema parity before restarting Core.

The 2026-07-23 session requires special handling. Run 394 used
`manual_naver_recovery` despite its PyKRX label. The stored columns
contained high, low, close, open in that order. The one-off script
read the first price as close and multiplied it by volume to estimate
turnover. Its mapper is absent from Git. The PyKRX runner now rejects
this unsupported trigger before opening a collection. Even if a run
is deleted, an invalid candle cannot pass as an unrelated price on
this date. Existing bars and decisions are historical evidence. Do
not rotate them in place.

New indicator computations use `load_recent_price_bars_by_symbol`.
The projected candle requires a complete independent post-close KIS J
match known before the next KRX open. Cash turnover requires equal
session volume and a value within the observed price range times
volume. Otherwise it is unknown. Missing price proof or a zero
reference close ends the usable price window. Do not splice older
bars across a gap. A proof query failure interrupts the computation
before rankings can be replaced with an empty result. A verified
post-halt change of reference price starts a new comparable series.
A no-trade bar carries a close but cannot establish an intraday low
or true range. ATR needs 14 consecutive ranges between traded
sessions after a suspension.

On a traded ex-rights date, comparing regular-session closes can create
a false gap even when neither day was halted. The scheduled run publishes
PyKRX enrichment before building price contexts, as in explicit technical
runs. Compare two adjacent post-close sector-classification observations
for the same instrument and market. Each observation must be captured at
or after its own session close, and captured, created and last updated
before the following KRX open and the calculation cutoff. Subtracting
the signed change from the current close must yield a positive reference
consistent with the reported percentage.
If this differs from that feed's previous close, start a new series.
Do not mix the sector close with the regular-session candle. Suppress
returns, gaps, ranks and peer comparisons that would cross the boundary.
New forecast windows record the source and proof. Validation of previously
issued forecasts retains their original source selection. A late or
inconsistent observation cannot prove a reset.

Price contexts, technical snapshots, action summaries and daily ranks
are computed before the KIS risk stage. If a stored post-close KIS J
snapshot confirms a halt on the previous KRX session and that candle
has zero open, high, low and volume, keep the first traded bar but
withhold comparisons across the halt until its reference is verified.
Zero volume alone does not establish a halt. A verified unchanged
reference restores the longer window on the next computation. A changed
reference keeps the shorter window. This check does not collect quotes
or rewrite previously published snapshots.

Raw quote history and frozen forecast replay retain their original
source versions. Compare derived results off-line with the original
symbol and ranking universe. Include peers in beta benchmarks,
percentiles and composite ranks. Do not overwrite previously published
agent inputs, dispatch new work or open a price repair batch to apply
this interpretation.

## Missing turnover in low-risk rankings

The scheduled and explicit price stages group rejected market amounts by session, board and reason in `run_metadata.turnover_frame_checks`. A higher or lower quantity with matching OHLC is counted separately from a price mismatch or an invalid market bar. These counters describe the initial fetch and do not admit a symbol for trading or change retry scope.

Before computing the 20-bar average, the low-risk service reads only gaps in that window. A dated PyKRX valuation quantity and amount must agree with a stored KIS J quote. KIS open, high, low, close and volume must match the saved bar, and the amount must fit its price range. All observations must have been available after that close and before the next open. The amount is a liquidity input only. The valuation close is never a replacement price.

The factor payload records supplemented dates in `inputs.pykrx_valuation_kis_j_v1`. Exact factor repair fingerprints the same input. A mismatch, late record or unavailable lookup leaves the original gap in place. The lookup makes no provider requests and never rewrites stored bars, previous rankings, forecasts or decisions.

When a full numeric recovery can finally run a previously skipped market risk filter before the next open, it refreshes the low-risk ranking, composite ranking and signal features in order. Each completed stage must prove publication for the same run, date and whole frozen membership. Recovery stops adding dependents at the first missing or narrower proof. Independently due numeric skips retain their normal checks. This never requests agent work.

## Rechecking a decision after a weekend

A FRED observation can expire while the market is closed. For a saved decision, the comparison reconstructs the earlier labels only when the same fetch aged from fresh to stale under an unchanged expiry limit and the live labels agree with the refreshed series. It still checks the full durable fingerprint. A changed observation or new fetch invalidates reuse. The live macro summary continues to report stale drivers as unknown. No saved decision or execution threshold is rewritten.

## Daily bar reconciliation (stored bars vs. the regular session)

[KRX all-stock prices](https://data.krx.co.kr/contents/MDC/STAT/standard/MDCSTAT015.jsp) specify regular-session historical OHLC and all-trades volume and cash. The same-day close field can carry a delayed [after-market](https://regulation.krx.co.kr/contents/RGL/03/03010301/RGL03010301.jsp) trade. Require a matching [regular-market capitalization](https://data.krx.co.kr/contents/MDC/EASY/main/MDCEASY002.jsp) and price times listed shares. Never combine a calculated close with high or low from another feed.

PyKRX's adjusted per-symbol series uses Naver. It and a late KIS J quote can both carry evening prices. Agreement between them or a second Naver chart cannot validate regular OHLC. Preserve earlier publications and frozen decisions. Review historical discrepancies by date and symbol before any separate audited repair.

The background runner checks the latest past KST session while the pipeline is idle, outside the CLOSED window. It compares up to 3,000 stored symbols by default (`DAILY_BAR_RECONCILIATION_SAMPLE_SIZE`) to two KRX historical frames, one per market. Only v3 reports settle this check.

- Price differences trigger `mismatch` and a warning. Volume-only differences remain advisory.
- Apply migration `20261226_0095` before deploying. Insert-only KRX repairs store the verified unpaired volume without creating a scheduled run. Replacement bars clear it. Missing or stale evidence remains a gap.
- An explicit backfill must name a trading day. A holiday cannot redirect the writer lock to the previous session.
- Manual KIS daily snapshots and KIS final-bar repair must preserve existing KRX price evidence. A rising cumulative volume cannot certify a new regular close.
- Report: `apps/api/var/daily-bar-reconciliation/<date>.json` (counts by field, up to 20 sample rows each for price and volume differences). A session settled as `ok` or `mismatch` is not fetched again, also across restarts; `reference_unavailable` (fewer than 80% of the sample answered) is retried at most three times per process, 30 minutes apart.
- Status: `GET /eod/status` → `background_runner.daily_bar_reconciliation`.
- One-off: `.venv/bin/python -m app.eod.daily_bar_reconciliation --market-date YYYY-MM-DD [--sample-size N]` (exit `0` ok, `3` mismatch, `1` failure).
- `DAILY_BAR_RECONCILIATION_ENABLED=false` turns the runner step off.

The check only reports. On a mismatch, compare the sample rows with a second regular-session source before changing anything.

## Daily progression under partial failures (since 2026-11-08)

A review of 2026-09-28..11-06 found that small, partial failures stopped the whole day: 6 of 26 sessions finished cleanly, five had no decisions at all, many finished after the next open. What changed:

- **Agent batches fail per symbol.** One item with a contract violation, no feedback object, or missing from the response used to fail its whole batch of up to 20 symbols; now only that symbol fails and the rest are stored. Responses whose symbol attribution is ambiguous (unexpected, duplicate or relabelled symbols) still fail the whole batch.
- **Summarizer JSON with a wrong-kind closer is repaired** (`"risk_flags": ["a"}` typed for `["a"]`, the most common cause of `response_contract_invalid:core_generated_fallback`, 410 rows in 15 days). Decider output is still never repaired.
- **A finished partial agent stage feeds the next one.** When the summary (or decider) run has finished all its attempts with some symbols completed, the daily follow-up chain starts the decider (or the next-open plan) instead of blocking it; the next stage fails only the symbols without their own upstream rows. Before: 2026-10-19 had 317 of 324 summaries and zero decisions.
- **Per-symbol investor flows need 95% coverage, not 99%.** KRX does not publish them for a stable ~4% of the universe, so the old floor blocked every downstream stage on ordinary days (2026-10-02, 10-12, 10-20).

Not changed: the stage executor used by resume runs keeps its stricter summary-cutoff proof, and an OpenClaw gateway outage still fails every dispatch. Both rules for the summaries -> deciders edge (first run: finished partial; resume: exact lineage proof) live side by side in `app/eod/agent_chain_gates.py`.

### Completed primary cohorts during data retries

A whole-market primary run can store an empty `run_metadata.symbols` list. This
does not mean its successful inputs still need analysis. Recovery resolves the
primary run linked by the exact EOD collection ID, validates its summary,
decider and plan completion proofs and original cutoff, then matches the input
publication proofs against the retry ledger. The request universe is distinct
from the smaller role-specific candidate scopes.

An interrupted later suffix must not hide that completed chain. Keep its consumed
input symbols when reconciling a later completed suffix marker; only newly
successful debt symbols can open another analysis continuation. Remaining DART
debt retains its exact stage/symbol retry scope. Unknown or corrupt completion
authority reports unavailable recovery evidence rather than authorizing broad
model replay. Preserve the original decisions and plans under their own
validation; never rerun models merely to reconstruct tracking metadata.

## Known ways a daily table ends up partially populated

These are behaviors of the current code, each observed in production data. Use `python -m app.internal.daily_coverage_audit` (see "Daily data coverage audit") to detect them; none of them is fixed by the audit itself.

1. **Follow-up cohort narrowing (DART-dependent factors only).** The daily follow-up chain runs `fundamentals_daily_refresh`, then `piotroski_filter`, then the factor group, and the DART-dependent steps (`advanced_value`, `unified_value`, `quality`, `composite`, and everything downstream such as `signal_features` and the decider) receive only the previous step's *successful* symbols (`admitted_symbols` in `run_factor_followup`, `app/eod/pykrx_pipeline_runner.py`). That is intentional: those factors need stored DART fundamentals. The price-only factors (`momentum`, `value`, `low_risk`, `beta`; `NON_DART_FACTOR_FOLLOWUP_STAGE_IDS`) are now admitted by the follow-up price cohort (`price_admitted_symbols`) whenever the DART cohort is narrower, so a DART backlog no longer shrinks them. Before this change, on 2026-11-04 the DART refresh succeeded for 82 of 2,769 symbols (`stale_incremental_backfill_deferred` for ~2,500) and all four price-only factor tables held 82 rows while the stages read 82/82. Coverage of the DART-dependent tables is still judged against their narrowed scope, so a large DART backlog still shows up there; fix it by running the DART catch-up (see item 4), not by widening those stages.
2. **A pending price-bar repair keeps Core from starting.** Core refuses to start while any `daily_price_bar_repair_batches` row is `pending` (`assert_no_pending_price_bar_rebuilds`). Observed 2026-11-01 to 2026-11-04: eight `missing-bar` batches (one trade date, ~10,000 rows) stayed pending for about three days, so no scheduled pipeline, news, intraday snapshot or buy-authority work ran on two trading days. Plan a repair window as a day-sized task, finish the closeout (`--rebuild-evaluations`, verify, `--complete`) the same day, and note that the startup error now reports the batch count, the oldest batch's age, and these steps.
3. **Catch-up runs skip current-only stages.** A run for an earlier date skips stages that can only observe "now" (`fundamentals_daily_refresh`, `signal_features`, news collection/enrichment, `macro_context_refresh`, `intraday_snapshots`) and records them as completed with no work. Observed for 2026-11-02 and 2026-11-03: `signal_features` is `completed 0/0` and the table has no rows for those dates. They cannot be reconstructed afterwards because the KIS ranking sources are live-only.
4. **DART backlog.** The daily fundamentals refresh defers stale symbols (`stale_incremental_backfill_deferred` in the stage's `state_histogram`) and leaves them as retry debt; the full backfill is a separate path (see `DART_FUNDAMENTALS_DAILY_INITIAL_BACKFILL_ENABLED` above). Observed 2026-11-05: 2,262 August financial-report events were still `pending` in `dart_disclosure_events`.

## Audit logging

- Default log directory: `apps/api/var/log`
- Incoming API log file: `api-requests.log`
- Outbound integration log file: `upstream-http.log`
- Rotation uses `RotatingFileHandler` with `API_LOG_ROTATION_MAX_BYTES` and `API_LOG_ROTATION_BACKUP_COUNT`
- Logged fields are metadata only: request ID, method, path/target URL, redacted query params, status, timing, content type/length, client IP, user agent, and error type/message when a call fails
- Request and response bodies are omitted by default; secrets such as bearer tokens, API keys, app secrets, cookies, and token-like query params are redacted
- KIS HTTP failures may add `kis_msg_cd` only when a response body no larger than 16 KiB contains a validated broker-code shape; account query values remain redacted and no response body or broker message text is logged

Local validation:

1. From `apps/api`, start the API with `python -m uvicorn app.main:app --reload`
2. Call `curl -i -H "Authorization: Bearer <token>" http://127.0.0.1:8000/health` when `UPSTREAM_BEARER_TOKEN` is set
3. Verify portfolio wiring with `curl -H "Authorization: Bearer <token>" http://127.0.0.1:8000/portfolio/summary` after setting `PORTFOLIO_ACCOUNT_REFERENCES`
4. Trigger an upstream-backed route such as `curl -H "Authorization: Bearer <token>" "http://127.0.0.1:8000/fx/koreaexim/rates?search_date=20260406&currency=USD"` when bearer auth is enabled
5. Inspect `var/log/api-requests.log` and `var/log/upstream-http.log`

## Next ops step
Set this up under a long-running process manager (LaunchAgent, systemd, pm2, or equivalent).

## DART notes

- Set `DART_API_KEY` in `apps/api/.env` before calling DART-backed endpoints.
- `DART_CORP_CODE_CACHE_TTL_SECONDS` controls how long the in-memory corp-code mapping is reused before refreshing from Open DART.
- `POST /disclosures/dart/sync/events` polls `list.json` over a rolling recent window and upserts by `rcept_no` into the disclosure-event tables.
- The DART machine-DB path now stores only periodic financial-report disclosures; non-financial DART events are intentionally skipped during persistence.
- `GET /disclosures/dart/sync/inspect` returns the latest sync run, recent runs, aggregate counts, and recent stored events.
- `POST /disclosures/dart/fundamentals/capture` consumes financial-report disclosure events, infers report-period identity from the filing name, fetches `fnlttSinglAcntAll`, and persists raw snapshots plus normalized rows/highlights.
- `GET /disclosures/dart/fundamentals/capture/inspect` returns the latest capture run, recent capture runs, capture summary counts, and recent financial events with capture state.
- `POST /disclosures/dart/fundamentals/backfill/current-universe` batches over the current active symbol universe, clamps the start boundary to 2015-01-01 or later, syncs only financial report events for that slice, and then captures only that slice's pending/failed fundamentals.
- DART fundamentals capture statuses are operationally meaningful: `pending` and `failed` are retryable; DART `[013]` financial-statement no-data responses become terminal `no_data`; filing/request inference problems become terminal `mapping_failed`.
- `POST /disclosures/dart/fundamentals/daily/run-if-due` is the steady-state incremental refresh path: for each selected active symbol it checks the latest resolved fundamentals receipt date, syncs only newer DART financial disclosures for that symbol, captures exact pending/failed event IDs for stale or missing symbols, and skips an already completed market date unless `force=true`. Limited daily runs prefer retryable events with fewer attempts and older receipt dates first.
- The daily fundamentals refresh path now also computes and upserts `daily_piotroski_filter_results` for the same market date. It stores one row for every evaluated symbol, including both passed and not-passed results, and returns `piotroski_filter` plus `piotroski_filter_error` in the refresh response.
- `GET /disclosures/dart/fundamentals/daily/inspect` reads persisted `dart_fundamentals_refresh_runs` summaries, including counts, sync run IDs, capture run IDs, and bounded symbol/event samples for operator review.
- Daily refresh and backfill results include `operator_buckets` so lookup/mapping errors such as `Unknown stock_code`, retryable capture failures, terminal no-data events, and remaining retryable backlog can be reviewed separately.
- For shell-driven continuation batches, prefer `python3.11 -m app.dart.backfill_current_universe ...` or keep the full `curl` URL quoted. Pass `--symbols 005930,000660` when repairing a reviewed exact active-symbol manifest; targeted mode rejects inactive or unknown stock codes before any DART provider call and reports the normalized manifest in its result. Unquoted `?` / `&` query strings can be eaten by the shell before the API request is sent.
- For unattended overnight runs, use `python3.11 -m app.dart.backfill_current_universe_runner ...`. It owns batch iteration, writes JSONL progress records to a log file, and exits non-zero on failure after logging the failing offset.
- Open DART filing search (`list.json`) and `fnlttSinglAcntAll` practical support starts in 2015, so `daily_price_bars` data before 2015 does not imply DART fundamentals availability before 2015.
- `GET /disclosures/dart/filings/document` streams the original filing package returned by Open DART `document.xml`; the response is binary and intended for agent-side parsing, not JSON inspection.
- `GET /disclosures/dart/filings/xbrl` streams the XBRL package returned by Open DART `fnlttXbrl.xml`; pass `report_code` when the filing package contains multiple regular-report windows.
- `DART_SYNC_RECENT_DAYS` sets the default rolling window size for the event sync, and `DART_SYNC_PAGE_COUNT` controls DART `list.json` page size.
- `DART_FUNDAMENTALS_MIN_BUSINESS_YEAR` defaults the fundamentals backfill floor to `2015`.
- `DART_FUNDAMENTALS_DEFAULT_REPORT_CODE` defaults the fundamentals slice to `11011` (annual report).
- `DART_FUNDAMENTALS_DEFAULT_FS_DIV` defaults the fundamentals slice to `CFS` (consolidated statements).
- `DART_FUNDAMENTALS_EVENT_TIMEOUT_SECONDS` bounds one fundamentals-capture event before it is marked failed and the batch moves on.
- `DART_FUNDAMENTALS_ANNUAL_EVENT_TIMEOUT_SECONDS` (default 240) replaces that limit for the audit-document step of annual-report (`사업보고서`) events. Measured on 2026-11-06, large financial-holding amended annual reports take 73–120s to download and parse, so the generic 60s limit made them time out on every retry and kept their symbols in `scope_retry_debt` indefinitely. A provider `[014]` (document no longer exists, typically an attachment-only amendment) is recorded as terminal `no_data` instead of retryable debt; other provider errors, including `[020]` quota, stay retryable. A document that exceeds the archive size limit is still retryable and is not changed here.
- `DART_FUNDAMENTALS_STALE_RUN_MINUTES` marks abandoned `running` capture runs as failed before a new capture batch starts.

## Korea Exim FX notes

- Set `KOREAEXIM_API_KEY` in `apps/api/.env` before calling the Korea Exim FX route.
- `GET /fx/koreaexim/rates` currently targets the Korea Exim `AP01` daily exchange-rate slice only.
- Optional query parameters: `search_date=YYYYMMDD`, `currency=USD`, and `fallback_days=0..10`.
- `KOREAEXIM_FALLBACK_DAYS` controls how many prior days the service searches when the requested date is a weekend or holiday.

## Market snapshot notes

- `GET /market/snapshot` is a production-facing dashboard dependency and now resolves KIS reads against the real domain by default, even when the broader process still uses `KIS_USE_MOCK=true` for other flows.
- During an open session, a single transient master/snapshot/plan-refresh exception stops that cycle from creating new BUY authority but does not revoke already delegated BUY watches. Revocation is staged after three consecutive failures of the same critical step; one successful run resets that step's failure streak. This preserves fail-closed dispatch while preventing a one-off KIS transport failure from collapsing the live watch set.
- Count one failure per started critical task. A task still in flight or a retry cooldown skips dispatch without counting a failure. A late success clears that task's streak. A late failure does not add a second timeout. The third independent failure still revokes affected BUY authority. A worker still running beyond its 600-second post-timeout cooldown separately triggers revocation on the next poll. A failed revocation call stays eligible for retry on the next poll.
- An open-session WAIT watch revoked for `current_live_market_evidence_unavailable` requires a newer same-session market allow, matching snapshot, agent, policy, destination, plan, original items, and a fully revoked ACK. Check the latest Exec readback against the terminal observation, including all four sources and zero fills, open quantity and position exposure. A historical rejection requires a bound raw order, no submission timestamp or broker order ID, and final rejection evidence before revocation. Incomplete or conflicting evidence and manual review remain closed.
- Keep the matching earlier revision and authority fingerprint when reducing the submission payload. If an older watch lost both the archive and terminal witness, reverse only the seven telemetry fields and require the canonical unblocked and revoked materials to reproduce their stored fingerprints plus the accepted dispatch revision. A malformed witness cannot fall back to reconstruction. Record the reconstruction explicitly. The restored watch gets a new dispatch identity and a fresh quantity assessment. Never replay the rejected order or carry its quantity forward.
- During dispatch proof, Core takes PostgreSQL `EXCLUSIVE NOWAIT` locks on the plan and current snapshot tables before any row locks. Ordinary reads continue. An active row writer causes a revision conflict. For a pending remote ACK, compare the existing dispatch ID against Exec readback on the next pass. Do not create a second dispatch or mark it accepted manually.
- Keep `MARKET_SNAPSHOT_KIS_USE_REAL=true` unless you intentionally want deploy preflight and smoke-check to fail the market snapshot path.
- Required deploy-time secrets for the route are `KIS_APP_KEY`, `KIS_APP_SECRET`, and `KOREAEXIM_API_KEY`.
- Use `GET /broker/kis/health` to inspect `market_snapshot_runtime` when deploy preflight or smoke-check reports a market snapshot readiness failure.

## ECOS notes

- Set `BOK_ECOS_API_KEY` in `apps/api/.env` before calling ECOS-backed endpoints.
- `BOK_API_KEY` and `BOK_BASE_URL` are still accepted as legacy fallback names, but `BOK_ECOS_API_KEY` and `BOK_ECOS_BASE_URL` are the canonical settings.

WAIT price observations use the Core KIS trade stream for both deciders and
save the first exact trade or crossing for each decision and KRX session.
Check the records from `apps/api` with
`python -m app.agent_context.wait_price_observations YYYY-MM-DD`. The daily
watch audit includes these records separately from simulated results. An
`enrolled` record is queued for observation and `not_observed` means no
qualifying touch was captured, which can include gaps in the quote stream.
An operator can enroll validated recovery snapshots for a specific session
with `--enroll-recovery SNAPSHOT_ID ...`. These records carry no order authority.

WAIT history also records the first best ask that meets the order trigger
and its displayed size. It separately records the first ask within the
chase limit when confirmed with a timestamped quote. Core checks KIS
multi-quote snapshots in batches during the regular session and also uses
the best ask carried on trade messages. Multi-quote evidence uses receipt
time, so the history can miss quotes between samples.

### Optional KRX research tape

Set `KRX_RESEARCH_TAPE_DIR` to an existing private absolute directory on the
research volume. The default is off. Live Core copies validated, subscribed
H0STCNT0 trades, H0STASP0 depth and existing REST snapshots into a
bounded queue. This adds no registrations, remote requests, production SQL,
order or agent work. The independent writer stores KST session files named
`krx-YYYY-MM-DD.sqlite3`. Missing storage, less than 2 GiB free or queue pressure
can lose observations. Check `realtime_prices.research_tape` in KIS health
for write errors, rejected rows, duplicates and drops. Archive closed files
offline according to available space. Unset the path and restart when idle to disable.

Read `observations` offline using read-only SQLite. Compare both exchange
and receipt timestamps against the decision cutoff. A REST sample has no
exchange time. Depth is ten ordered arrays of ask, bid, ask size, bid size.
Auction and VI reference prices in existing packets are indicative only.
No preopen subscription or inferred VI event is created. The `minute_bars`
view computes observed OHLCV and volume-weighted prices from confirmed trades.
Its volume_gap can detect internal gaps but cannot prove full-minute coverage.
Exec remains the source of broker order events and linked fills. Use its
weekly slippage export for validated decision-time execution evidence.

Trade capture is independent of closing-price persistence. Only subscribed
regular-session trades with matching business date and exchange time qualify.
Inactive or unverified sessions exclude trades even if their prices are valid.
The live recorder can run without closing-price history. Mock mode never starts it.
A backward adjustment to the host clock can make exchange times appear
ahead of receipt. For research only, the recorder retains both timestamps
when the lead is at most three seconds. Trades still require the correct
business date and session. An ahead trade cannot update the last-price
checkpoint. An ahead book clears the live book and cannot supply WAIT or
order matching. The stale limits remain 30 seconds for trades and two for books.

Health reports pre-queue exclusions in `research_excluded_trades`. On graceful
shutdown, look for `KRX tape shutdown counters` in Core logs for process totals
including invalid trade frames, exclusions, recorder errors and writer counts.
An abrupt process loss can prevent this summary. New process counters start at zero.
While disk space remains low, the writer drops failed batches
and waits one second between attempts. The queue can fill and dropped counts
can rise rapidly. Shutdown allows two seconds to drain. A timeout warning
reports the queue length, excluding the batch already held by the writer.
Files use SQLite schema version 1.

### Optional post-close research job

Use the [post-close collector](docs/KRX_RESEARCH_ARCHIVE.md#post-close-research-collection)
under a separate OS schedule. It consumes the terminal live-progress snapshot
and writes to private research storage. A partial research receipt needs
source-level inspection and cannot change daily completion, plans or orders.

For delayed [FSC research snapshots](docs/KRX_RESEARCH_ARCHIVE.md#optional-financial-services-commission-data),
add the separate private key file with `--fsc-credentials`. Store the decoded
portal key. HTTPX encodes the query parameter once. Check source_day,
observed_at and review counts under each fsc-* directory. Remove the option
to stop these reads without changing Core, broker or KRX access.
