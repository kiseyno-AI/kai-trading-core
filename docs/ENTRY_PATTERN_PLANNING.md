# Role-specific entry-pattern planning and selection

Core includes `signal_decider_policy.entry_pattern_policy` in new final-decider
requests for market dates from **2026-12-04**, following the operator's approval
to use the researched conditions in the 2026-12-07 purchase plans.

The prompt context remains advisory price-planning guidance. Each independent
decider assesses its source condition and independently supported prices. The
selection policy depends on the KRX source date. From **2026-12-18** the
decision's own confidence controls the score gate. Earlier snapshots retain
their historical interpretation. The following patterns describe research
hypotheses and cannot grant current buy authority.

| Role | Signed source candle, `(close/open-1)*100` | Supported trigger-plan price condition |
|---|---|---|
| `short-term-decider` | -1% through +4%, inclusive | `trigger_price <= source_close` |
| `signal-decider` | at least +5% | `(target-W)/(W-stop) >= 2`, with positive risk |

For the signal pattern, `W` is the chase cap for an `at_or_above` plan and the
trigger for `at_or_below`. The gross reward/risk test requires positive risk.
Core/Exec still apply their separate net-cost and risk checks. The postprocessor
never invents trigger/chase prices or moves prices to obtain a match.

The pure builder accepts only finite positive open/close values for the exact
source market date. It preserves the candle's sign and inclusive boundaries.
It reads no provider, database, account, or live quote. The schema carries the
role, activation date, research cutoff, source facts, match status, and price
condition. Both normal and compact prompts preserve the exact context.

## Current trigger-WAIT policy from 2026-12-18

`entry_selection_20261218_v2` uses the individual `confidence_score_10` as
`entry_score_10` for both KRX lanes. The score must be within 1–10. The
configured floor (default 6) applies before rounding, both in planning and
Core sizing. Source-date facts, coherent positive whole-won prices and
positive upside after configured costs are required. An explicit invalid
forecast cannot use a price fallback. Missing evidence yields `unavailable`
and an explicit reason. A valid plan has `status=scored`, with separate
`pattern_matched`, `source_condition_matched` and `price_condition_matched`
flags. The historical flags have zero weight. Equal individual scores are
possible. Neither a pattern nor an action supplies a preset score.

Each decider assesses success given an executable trigger, separately from
the likelihood of touching the trigger. Short-term decisions emphasize
intraday follow-through and participation. Signal decisions consider the
catalyst, daily trend and overnight risk. Unchanged quality, portfolio and
market guards still apply. A signal calibration veto or adjusted threshold
stays in Core. A price-dependent reward/risk shortfall can await a live
quote only when covered by Exec's 1.80 full-cost floor. Quantity checks
compare the persisted plan and the source before allocation. Pending
acknowledgements retain their original payload.

When changing the configured cost, refresh unsubmitted plans from their
original snapshots before sizing. A stale selection excludes that plan
from allocation. A floor change can regenerate a definitively failed
initial dispatch. An accepted request or an unresolved acknowledgement
cannot be replaced this way.

### Offline comparison

`entry_selection.shadow_score_10` never grants eligibility or sizing weight.
Let `m` be model confidence and `W` the short-term chase cap or signal trigger.
Deduct the configured planning cost from target upside, capped first by any
reported forecast. Add that cost to the distance from W to the stop. Divide
net reward by this risk and cap the result at 3 to limit extreme targets.
The trial score is `10*m*r/(m*r + 10-m)` for this capped ratio r. Its threshold
is a research comparison only. Neither score is a calibrated probability.
The weekly review reports per-role score counts, distinct values and floor
counts. It compares the saved shadow score only when the plan was known by
the observed ask entry. Missing or late evidence gets no substituted score.
No research result promotes itself into production.

## Legacy selection for 2026-12-04 through 2026-12-17

The historical policy ID is `entry_pattern_selection_20261206_v1`.

The selection applies only to either supported decider's original WAIT from a
source market date in this interval, with a complete `trigger_limit`
contract. A short-term `watch_for_trigger` is the WAIT-compatible tactical
contract. Both lanes remain independent. Ordinary BUY/next-open decisions,
REJECT, AVOID_CHASE, and dates outside this policy retain their existing path.

For a covered WAIT, the role's pattern is required. A missing source fact,
invalid contract, or unmatched pattern cannot regain entry authority through
the raw model score. There is no `model_score >= threshold OR pattern` union.
The model's confidence is preserved as descriptive evidence.

For a matched pattern, the entry score is the realized closed-cash profit share:

`entry_score_10 = 10 * G / (G + L)`

`G` is the sum of positive closed-trade cash results and `L` is the absolute
sum of negative closed-trade cash results after a **200 bp round-trip cost
stress**. Open positions do not contribute. This is a bounded transformation
of realized profit factor `G/L`, following the realized-only convention in
[TradingView's profit-factor definition](https://www.tradingview.com/support/solutions/43000681698-profit-factor/).
The transformation is this policy's descriptive score; it is not an LLM
rescore, predicted return, win rate, or calibrated future probability.

| Role pattern | Closed trades | Stressed `G` | Stressed `L` | Entry score / 10 |
|---|---:|---:|---:|---:|
| Short-term candle and trigger | 18 | 3.85545463606267931 | 4.30203278161756955 | 4.726277 |
| Signal candle and gross reward/risk | 10 | 5.5681551489070042 | 2.35874517549864095 | 7.024379 |

The existing threshold of **6** compares against this entry score for covered
WAITs. A signal pattern can therefore pass selection despite model confidence
below 6; the current short-term pattern score remains below 6 despite a pattern
match. Selection only determines whether a conditional watch may proceed to
the remaining guards. It does not convert the stored WAIT into a BUY or grant
permission to submit an order. Source/cohort authority, trigger/chase checks,
account and portfolio limits, quantity sizing, kill switch, market risk-off,
cost gates and execution-time rechecks remain mandatory.
The score threshold 6 corresponds to a stressed realized profit factor of 1.5;
it is not a 60% predicted win probability.

The handoff validates each unsubmitted signal contract before sizing. A stale
REJECT/AVOID_CHASE or invalid trigger contract receives an individual error
without blocking valid candidates in its account/role group. Preview does not
persist these errors, and concurrent accepted/pending plans stay visible to
quantity reservation checks. The strict payload builder remains a final fence.
Complete WAIT four-price contracts do not require descriptive
`trigger_conditions` prose. Original BUYs retain their existing nonempty-list
validation.

For a scored signal WAIT or a legacy matched WAIT on the Exec path, an absent model
`expected_return_pct` may use the original validated trigger contract's gross
upside as the performance-gate return input. The conservative reference is the
validated chase cap, independently of the pattern test's `W`. With trigger
1610, chase 1620, target 1750 and stop 1576, this gives **8.024691%** gross
upside and **2.9545** gross reward/risk. The model's reported return remains
`None`; this is price geometry, not a new model estimate.

`expected_return_economics` records
`return_input_basis=trigger_contract_gross_upside` and
`reference_price_basis=validated_trigger_chase_limit`. With canonical
closed-market cost absence its status remains `pending_live_cost_confirmation`;
Exec's existing broker-boundary final full-cost guard must pass before an
order. Positive reported returns remain visible and capped by the validated
economics. Explicit zero, negative or nonfinite reported returns remain
blocking. Ordinary BUYs and pre-activation decisions keep their existing path.

## Historical evidence and limits

The evidence cutoff is **2026-12-04**, from the frozen primary WAIT-plan CSV
with SHA-256
`73618d0c1c9a3c43de3e537e71757d56511ab52ab8a6cf64d0e2a8df58cea043`.
The discovery search examined **4,153 primary post-hoc trials**. These small
role samples were selected retrospectively; the score is explicitly
`IN_SAMPLE`, with `calibrated_probability=false`. Multiple testing can select
apparently strong historical strategies by chance; see
[Bailey et al., The Probability of Backtest Overfitting](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf).

The frozen comparison used the same 421 input plans and fixed research
quantities. It does not establish performance for the new quantity allocation.

| Selection | Return at 100 bp | Maximum drawdown at 100 bp |
|---|---:|---:|
| Existing raw score at least 6 | -11.4167% | — |
| Existing raw score or pattern union | -6.2233% | — |
| Pattern required | +4.3677% | -1.4148% |

The pattern-required replay at 200 bp returned **+3.0070%**, with maximum
drawdown **-1.5187%**. The legacy policy therefore excluded unmatched plans. In that regime every
matched short-term proposal failed at 6 and every matched signal proposal
passed the base floor regardless of model confidence.

A second replay used the actual `calculate_core_quantity_targets` function on
a synthetic KRW 100 million shared account, whole shares, original holding
windows, stop-first daily-bar paths, five positions per role, and fee-reserved
orderable cash. At 100 bp, raw-score admission returned **-18.7719%**, while
pattern-required admission returned **+6.9363%** with **-1.9285%** drawdown. At
200 bp the pattern returned **+4.8252%** with **-2.1143%** drawdown. Its twelve
fills comprised ten closed trades and two marked-open positions.

Historical reported expected returns, production liquidity limits, monetary
caps and two-hour quantity refreshes were unavailable for that replay. The
calculator's existing 1.5% stop/ATR-distance budget excludes fees and gaps;
modeled stop losses including costs can exceed that price-distance fraction.
These are retrospective synthetic experiments, not production account returns
or forecasts. Live account, cost, sizing and execution checks remain required.

## Public read contract

Decision list/detail/diagnostics reads expose the original
`decision.confidence_score_10`, its explicit
`decision.model_confidence_score_10` alias, and the derived
`decision.entry_score_10`. Their top-level `entry_selection` contains
`schema_version=entry_selection_v1`, the selection policy version, applicability
and match status, score basis, role pattern, frozen source/price facts, and
research evidence. Persisted plan inspection and compact overview expose the
same separate entry-score/selection fields. Outside this WAIT policy,
`applied=false`, `status=model_only`, and `score_basis=model_confidence` retain
the existing model-score path. For a covered WAIT, an absent entry score must
not be replaced by model confidence; `not_matched` and `unavailable` remain
explicit selection failures. From 2026-12-18 a pattern miss is diagnostic
and receives its own score when all required inputs are valid.

The read projection does not rewrite immutable decision snapshots, their
request/response payloads, or the model score. The selection policy version is
separate from the decider policy and source-generation fingerprints.

## Persistence and scoped refresh

The context participates in normal and durable decision-input fingerprints.
Persisted revalidation rebuilds dispatched pattern facts from the same source
date. Legacy requests without the field retain that absence. Updating this
context does not itself force redispatch of completed feedback.

For the approved 2026-12-07 plan refresh, reuse the **357 completed summaries**
and **160 immutable decisions** for the 2026-12-04 source cohort. Bind the
actual latest completed feedback parent's native proof: in this recovery,
`7000d8…` reuses the same 160 decisions, cutoff and summary cohort as
`699c7…`; do not pin the earlier parent merely because its snapshots are reused.
Before any plan write, validate native admission of all 160 decisions against
that exact completed proof. Refresh only the `next_open_execution_plan`
postprocessing from that authority. Completion status reads resolve a strong
child plan proof to its exact historical parent; correcting that projection
does not require editing durable lineage or rerunning a stage.
Do not rerun collection, summaries, or final deciders, and do not manufacture
new model confidence or request payloads. Keep source-generation v1 unchanged;
the separate selection-policy version accounts for this deterministic update.
Preserve exact source run, cutoff, role/symbol scope, snapshot identity and
prices. A missing source proof remains a blocker, never a prerequisite bypass.

Deploy only a reviewed commit already on the remote, verify health and the
served revision, then refresh the bounded persisted plan. Inspect with
`refresh=false` and the compact overview; the market-open dispatch endpoint is
not an inspection tool. No extra live order or execution call is needed for
this score/plan refresh. Any future change to the actual prompt contract has
its own explicitly scoped final-decider refresh; it is not required here.
