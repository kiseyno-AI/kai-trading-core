# Weekly monitoring review and improvement proposal

Recorded on November 30, 2026 (America/New_York). Reviewed KRX sessions:
November 23–27, with November 30 shown separately. Session boundaries and
dates below use Asia/Seoul. This is a one-off stored-evidence analysis and a
development proposal; it does not activate a policy or fix the scheduled job.

## Finding

There is a measurable break between monitoring, learning, and improvement.
Daily Review completed for all five sessions, but Observatory has no reader
for its reports. The external weekly job has no recorded run after November
14 KST and its loaded launchd service last exited with `78: EX_CONFIG`.
The exact cause of that launch failure remains unverified.

Zero executed buys is operationally worth investigating. In the reviewed
stored execution plans, every candidate failed the configured confidence
threshold. However, the observed paper results do not support buying every
WAIT or simply lowering that threshold: the known closed subset lost money,
and many open outcomes have missing paths. Establishing whether the policy
misses profitable opportunities requires a complete, comparable cohort.

## Observed funnel

A registration is one session/symbol/decider record. Repeated polls are not
new opportunities. The two deciders remain separate, including overlapping
symbols.

| Session | Signal registrations | Signal in-band ask observations | Short-term registrations | Short-term in-band ask observations |
| --- | ---: | ---: | ---: | ---: |
| Nov 23 | 5 | 4 | 0 | 0 |
| Nov 24 | 4 | 3 | 0 | 0 |
| Nov 25 | 68 | 44 | 1 | 0 |
| Nov 26 | 32 | 16 | 3 | 1 |
| Nov 27 | 56 | 33 | 3 | 1 |
| **Week** | **165** | **100** | **7** | **2** |
| Nov 30, separate | 56 | 29 | 2 | 1 |

The weekly unique-symbol counts are 108 and 4 respectively. An in-band ask
means a timestamped best offer inside the entry range with positive displayed
size. It establishes an observed offer, not continuous liquidity or a broker
fill. Recorded trade-price touches/crosses number only 1 for signal and 0
for short-term during the week; sparse trade packets cannot establish that
the remaining stocks never touched their triggers.

### Why the stored plans did not enter Exec monitoring

| Target sessions and role | Stored plans | Confidence range / 10 | Below configured 6.0 | Exec monitoring active |
| --- | ---: | --- | ---: | ---: |
| Nov 23–27 signal | 161 | 3.0–5.5 | 161 | 0 |
| Nov 23–27 short-term | 7 | 3.6–5.3 | 7 | 0 |
| Nov 30 signal | 56 | 3.5–5.6 | 56 | 0 |
| Nov 30 short-term | 2 | 4.0–4.2 | 2 | 0 |

Every row has the root blocking reason `confidence_below_threshold` and an
inactive Exec handoff. Core observation and Exec order eligibility therefore
have different counts by design. This is a policy result, not evidence that
the daily process failed. These plan rows are the bounded KRX decider cohort,
not an audit of manual orders or every other strategy.

The four November 24 signal registrations have no same-target-date plan row
in this query. Their lineage needs reconciliation before presenting a single
fully joined conversion rate. Do not drop them or invent a missing plan.

## Paper outcomes

For the **new November 23–27 monitoring cohort**, evaluated at the November
27 regular-session cutoff:

| Measure | Signal | Short-term |
| --- | ---: | ---: |
| Registrations | 165 | 7 |
| Simulated entries | 97 | 2 |
| Closed by cutoff | 28 | 0 |
| Target / stop exits | 4 / 24 | 0 / 0 |
| Closed subset gross weighted return | -1.9146% | unavailable |
| Closed subset net weighted return | **-2.4098%** | unavailable |
| Open | 69 | 2 |
| Open with usable marks | 27 | 1 |
| Open with restart path gaps | **42** | 1 |
| No simulated entry | 64 pending + 4 missing inputs | 5 pending |

Three of the signal in-band observations lacked the frozen inputs necessary
for a paper entry, explaining 100 offer observations versus 97 entries. The
four missing-input rows lack paper sizing/cost provenance; missing values
are not zero returns.

Returns use frozen paper entry capital as weights and the ledger's existing
50 bp round-trip cost assumption. This is a simulation assumption, not
verified broker charges. Net P&L subtracts half the cost rate on entry
turnover and half on exit turnover. It is not an arithmetic mean of trades
or an account-level weekly return. The signal closed-subset win count is
not a full-cohort win rate: unresolved and open positions are censored.

For a different question—**all positions exiting during the week**, including
earlier cohorts—signal has 50 exits: 5 target and 45 stop exits, with net
weighted return -2.6902%. These comprise 22 earlier-cohort exits and the 28
new-cohort exits above. Do not add these overlapping sets. Replaying only
evidence available by each cutoff, excluding later reconstruction, gives
the same 50 exits and return.

On **November 30**, 28 new signal entries include 1 target exit and 27 open
positions; 1 new short-term entry remains open. Including carry, the 9 signal
exits that day have gross +0.2152% and net -0.2854%. One is a new-cohort exit
and eight are carry. This illustrates cost sensitivity, not a stable edge.

Open marks are last confirmed REST order-book observations, not session
closes. On November 27, 5 of 27 usable signal marks are over five minutes
old; the oldest is 29m23s before cutoff. Do not mix these unrealized marks
with closed returns or claim complete performance while 42 new-cohort paths
are unresolved. Registrations and event counts also do not establish
continuous full-session coverage.

## Why the user cannot see or use the daily findings

Core's stored `GET /agent-context/daily-review?limit=10` succeeds. Observatory
has neither a daily-review proxy route nor a report component in Trading.
Its existing win-rate and hypothetical-return cards do not display review
findings. Verified against the running local service and matching served
sources; the public origin's authenticated browser behavior was not verified.

The November 30 review distinguishes thin displayed liquidity, unconfirmed
trade-price recovery, paper costs and incomplete paths. Its signal candidate
is `ready_for_review`; the short-term candidate is `unchanged`. Across the
five reviewed sessions, signal produced two `ready_for_review`, two
`insufficient_evidence` and one `unchanged`; short-term stayed unchanged.
November 30 adds another signal draft. These states are proposals, not
installed changes, so a completed review alone cannot improve live policy.

The other weekly paths do not close this gap:

- The latest persisted weekly-learning artifacts cover November 9–13 and
  expire November 27. Current latest lookup returns unavailable with
  `artifact_evidence_contract_invalid`. The last external narrative report
  declared failure because no realized trades were available. Its wrapper
  also publishes learning before running narrative analysis, coupling report
  availability to a separate publisher.
- Weekly calibration uses older signal-decider daily-bar cohorts, with a
  90-day window ending before a horizon-dependent maturity buffer. It is not
  the latest week's two-role observed WAIT ledger analysis. The legacy
  weekly postmortem is separate again.
- The guarded [improvement loop](../AGENT_IMPROVEMENT_LOOP.md) can propose
  calibration PRs from signal-lab findings. Daily Review's draft state does
  not itself enter or complete that workflow. Do not equate a stored draft,
  a weekly artifact, a PR, and a deployed contract.

## Small, ordered development slices

### 1. Make the existing findings visible

Add a lazy Daily/Weekly Review section inside Observatory Trading. Start
with a server-side reader for Core's existing daily endpoint and the normal
admin boundary. Show date, Core run status (`running`, `retry_wait`,
`completed`, `failed`), the two deciders, findings, candidate status and version
hashes, and whether any change was actually reviewed/deployed. Show partial
evidence coverage separately from run status. The existing endpoint omits
contract text; a candidate diff needs separately scoped access. Keep account
identity, quantities, investment amounts and
credentials out of the response. Plain-text findings must not execute HTML.
Acceptance: the five dates and November 30 can be read without triggering an
agent, quote refresh, weekly publication or order call.

### 2. Produce one durable weekly observed-outcome report

Reuse the WAIT ledger and daily-review inputs rather than introduce another
trading engine. Aggregate the previous complete KRX week, keep carry and new
cohorts separate, deduplicate immutable decision IDs, and preserve the
decision/model/policy versions and economic/publication cutoffs. Read after
stored close evidence is available; the 16:30 review can precede later EOD
collection, so an unavailable close at that cutoff is not automatically a
collection failure.

Give the independent job weekday catch-up and an idempotent week/source
identity. Fix its proven launch failure before claiming scheduling works.
Report generation must complete even when no real trades exist or the
optional learning publisher fails. A normal no-trade week can be
`completed_no_trades`; partial coverage remains explicit. No report job may
block the daily process, monitoring or orders.

### 3. Make coverage and the zero-buy explanation actionable

Persist observation watermarks and restore the relevant monitor/ledger
ownership across restarts. Keep unobserved intervals unknown; sparse daily
bars cannot reconstruct the first target/stop event. Expose path gaps,
quote freshness and actual close provenance. Reconcile November 24's four
registrations with the plan lineage before scoring conversion.

Produce one primary stage/reason per decision: candidate, actionable WAIT,
Core observed, score eligible, Exec accepted, trigger observed, order sent,
filled and closed. Preserve secondary safety reasons separately. A quiet
day with price opportunities must identify whether scores, economics,
market/account policy, missing evidence or execution stopped the transition.
Verification covers restart, stale marks, missing close, zero fills,
overlapping roles, no double counting and no writes/provider calls on GET.

### 4. Test an improvement against a frozen baseline

Define the score's event and horizon independently for each role and model
version: e.g. target before stop within the supplied holding window after a
supported entry. Test score ordering, calibration and cost-adjusted outcome
coverage before treating 6/10 as a validated probability threshold. Shared
numeric scales alone do not establish equivalent meaning across roles.
Keep the raw model score separate from any empirically calibrated result.

Estimate entry probability and conditional net payoff separately where
evidence permits. A useful research objective is
`P(entry before expiry) × E(net return | supported entry)`, together with
exposure, drawdown, capacity and cash opportunity cost. A target-price upside
alone is not expected profit. Unobserved labels remain unknown.

The next hypothesis is whether the score rejects otherwise well-supported
opportunities **with positive conservative net outcomes**. The present closed
subset does not demonstrate that. Fix coverage first, then predeclare one
challenger per role, with one changed rule, frozen inputs, cost assumptions,
comparison window and rejection criteria. Compare paired contemporaneous
decisions and day/week blocks with the unchanged baseline and cash; include
an appropriate market benchmark when returns are available. Do not select
only stocks that rose afterward or repeatedly optimize this same week.

Promotion requires adequate mature outcomes and coverage, credible net
improvement at acceptable risk, a reviewed versioned change and rollback
criteria. The existing guarded PR flow can carry an eligible calibration
note; execution-code changes need their own normal review. The independent
US-rebound experiment remains a separately evaluated policy, with no blanket
score bonus or automatic WAIT-to-BUY conversion.

## Research basis and limits

These are evaluation principles and local design inferences, not evidence of
a profitable KRX strategy or of a particular score cutoff:

- [Martin and Schöneborn (2011)](https://arxiv.org/abs/1103.4934) derive a
  no-trade region under a specific mean-reversion/cost model. This supports
  measuring net benefit instead of rewarding trade activity; its assumptions
  do not establish this system's optimal trading frequency.
- [Tian et al. (EMNLP 2023)](https://aclanthology.org/2023.emnlp-main.330/)
  study confidence calibration on factual QA. Their results motivate testing
  score meaning locally; they do not validate these current trading models
  or convert a score directly into a trading success probability.
- [HftBacktest's fill-model documentation](https://hftbacktest.readthedocs.io/en/latest/order_fill.html)
  describes queue, liquidity and replay-impact limitations. Here, displayed
  offers and paper entries remain distinct from executable fills.
- [Bailey et al. (2015)](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf)
  address selection overfitting. Record all hypotheses, freeze a forward
  challenger and preserve untouched evaluation data. Purge training labels
  unresolved or overlapping at the evaluation boundary. New prompts on old
  snapshots are retrospective unless the model's historical knowledge can
  be established.

Five correlated sessions, a selected closed subset and incomplete open paths
cannot establish strategy superiority, the correct cutoff or guaranteed
missed profit. The immediate justified changes are report visibility,
reliable weekly reporting and evidence continuity. A live selection change
needs the subsequent experiment.

## Evidence and verification

Inspected Core revision `c9500eb77648d9f8a25fededff6e647644e6c641` and the
running local Core/Observatory. Used bounded PostgreSQL reads in explicit
read-only transactions, stored observations and event replay. No agents,
providers, orders, publishers, recovery writes or deployment were invoked.
Private aggregates were checked for cohort partitions and strict cutoff
agreement; monetary totals, accounts and planned quantities are omitted.

Relevant current sources:

- [Daily Review inputs](../../apps/api/app/side_agents/daily_review_inputs.py),
  [daily job](../../apps/api/app/side_agents/daily_review.py),
  [daily contract](../DAILY_REVIEW.md).
- [WAIT event ledger](../../apps/api/app/agent_context/wait_paper_ledger.py)
  and [paper contract](../WAIT_PAPER_LEDGER.md).
- [Plan gates](../../apps/api/app/orders/next_open_execution.py),
  [handoff](../../apps/api/app/orders/exec_integration.py) and
  [settings](../../apps/api/app/core/settings.py).
- [Weekly artifact service](../../apps/api/app/agent_context/signal_decider_weekly_learning_service.py)
  and [guarded improvement](../AGENT_IMPROVEMENT_LOOP.md).
- External job: `~/.openclaw/workspace/jobs/weekly-trading-analysis/run.sh`;
  inspected catalog, launchd state and stored November 14 KST report.
- Observatory: `public/app.js`, `public/trading.js`, `lib/trading.mjs`, served
  local routes and source matches. No legacy trading-web investigation.

Unverified: exact launchd exit-78 cause, complete broker-wide fills,
November 24 lineage, missing intraday paths, and profitable forward
performance. This change records evidence and a proposal only.
