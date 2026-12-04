# Separate entry quality from missed opportunities

This investigation compares profitable and losing stored opportunities and fixes
three interpretation errors before proposing another entry filter. It does not
promote a profitable model or authorize orders. The five earlier unsuccessful
model experiments remain part of the research record.

## Correct the feedback target first

The calibration label `negative_outcome` includes `bad_buy`,
`missed_opportunity_after_wait`, and `missed_opportunity_after_reject`.
Consequently, a high mixed negative rate can describe profitable opportunities
that were declined rather than poor BUY decisions. These labels are horizon
evaluation judgments, not observed executed, cost-adjusted trade returns.

The rolling fallback could make these aggregates deterministically eligible.
An overall mixed negative rate above the positive rate by 0.10, or a matching
negative feature bucket, could then increase BUY confidence and return floors.
A pure example with 27 missed WAITs, three correct WAITs and **zero BUYs** raised
the confidence floor from 6 to 7. A matching mixed-action bucket independently
reproduced the problem. Missed-only negative clusters could also emit a generic
confidence-reduction hint.

The correction uses validated action/grade counts and at least three resolved
`good_buy`/`bad_buy` grades for BUY-specific adverse rates. Both the overall and
bucket paths use this evidence. The 60%-bad-plus-negative-return branch uses a
BUY-only close-return mean, not the mixed-action mean. Legacy mixed rates without
BUY support do not provide an extra risk-tightening signal; base economics,
confidence, reward/risk and separately approved active rule checks still run.
Missed opportunities remain entry-condition review evidence. They do not
automatically lower confidence, increase scores or authorize a BUY.

A bounded audit of 21,039 strict pre-open role snapshots found 1,640 signal
contexts with manual review and deterministic eligibility both true. These
represented 14 distinct scalar context signatures, all without a BUY grade.
Of those snapshots, 1,329 satisfied the old overall tightening predicate:
1,104 WAITs and 225 REJECTs. These are repeated attached inputs, **not** 1,329
blocked BUY orders or measured lost profits. Other execution checks and the
causal effect on subsequent LLM judgments were not replayed by that count.

## Keep the decider roles separate

The existing published weekly/calibration report is a signal-model cohort with
a default five-session horizon. New short-term requests must not inherit that
signal report. Their own role-specific `monitor_learning` remains available.
Signal artifact identity, date checks and rolling fallback remain in place.

An already-dispatched short-term request may retain its exact published advisory
criteria during validation only when `deterministic_gate_eligible` is explicitly
`false`. This preserves the frozen request fingerprint without loading new
signal evidence or granting authority. New short-term requests receive no such
mis-scoped criteria. Missing or truthy/ambiguous eligibility is not grandfathered.

## Reconstruct entry direction before comparing outcomes

The report-only one-session watch audit previously simulated all WAITs as
breakouts. The canonical observer uses below-trigger entry for signal WAIT and
above-trigger entry for effective short-term `watch_for_trigger`. A complete
short-term plain WAIT can be promoted by the canonical resolver; raw action text
alone is insufficient.

The audit now uses that resolver and records its direction and inference basis.
A below-trigger opening below the stop is not a valid entry. An opening above
the chase cap can still permit a later valid pullback. A daily high reached
before a pullback entry cannot prove a subsequent target exit; without a close
that proves the later crossing, the report retains a conservative close result.
Ambiguous target/stop bars remain stop-first. Current inference is labelled as
such rather than asserted to be independently recorded historical execution.

This audit remains a one-session gross-price diagnostic. It is separate from
the observer-backed, cost-aware WAIT paper ledger and from the multi-session
calibration judgments. Its values must not be substituted for realized P&L.

## Candidate entry conditions, not active gates

The stored feature contrast was expanded from 2,729 to 8,381 usable rows by
retaining the 5,652 lower-turnover-proxy rows for description. Exact approved
source/calendar checks remained. Original admitted features and labels match
exactly. Missing raw trading value is not zero liquidity, and a close-times-volume
proxy is not executable turnover evidence.

The most persistent relative differences suggested two distinct hypotheses:

- Short-term: review excessive preceding five-session gains. The early,
  date-balanced feature median was 1.9047619%.
- Signal: review excessive distance above the 20-session average. The analogous
  median was 2.9045643%.

These thresholds were feature medians rather than optimized payoff cutoffs,
but the choice of which features to investigate followed observed contrasts.
The old-period comparison is therefore exploratory. A blanket ATR veto was not
supported consistently across horizons and liquidity strata. The apparent
positive date average for low-confidence signal opportunities was concentrated
in one day/name; its row average and best-day-excluded average were negative.
It does not establish that lowering the confidence floor improves profit.

The sixth protocol freezes baseline, each individual condition and their
conjunction before reading newly resolved December 3/4 prices. It replays
original complete WAIT plans with direction provenance and verifies their
frozen reference prices against stored bars. It compares the recognized upper
endpoint of the original holding range, with a separately labelled fixed 1/3
session sensitivity. Same-capital portfolios retain unfilled reservations,
unknown paths and censored holdings, and charge 50/80/100bp cost scenarios on
the actual entry/exit legs. No REJECT or AVOID_CHASE becomes trade permission.
Two newly resolved dates alone cannot establish a validated trading rule.

### Original-price results reject the simple filters

The 100bp scenario below uses **all admitted WAIT opportunities**, including
scores below six. It is not a replay of all current Core/Exec authorization
checks. In particular, a coherent price plan need not satisfy the current
transaction-cost-adjusted reward/risk floor at its actual executable price.
The portfolios start separately for each period and retain open holdings at a
fee-adjusted cutoff mark; MTM is not fully closed profit.

| Role / period | Original-plan baseline | Frozen role-specific filter | Interpretation |
|---|---:|---:|---|
| Short / Nov 2-Dec 2 | +0.862748% MTM | -1.145653% | Ret5 cutoff removed profitable original plans |
| Signal / Nov 2-Dec 2 | -2.148771% MTM | -7.259598% MTM | MA20 cutoff made this sample worse |
| Short / newly resolved Dec 3-4 | +0.963570%, closed | -0.393897%, closed | Three fills from one source date; not validation |
| Signal / newly resolved Dec 3-4 | -2.564418% MTM | -0.883158% MTM | Smaller open mark loss, no positive-profit proof |

All newly admitted plans had scores below six. The corresponding score-at-least-six
portfolios stayed in cash. This does not establish that the threshold should be
lowered: there were only three completed short trades from one judgment date,
one winner and two losers. Removing the best source date removes that profit.
Several earlier-period portfolios have unidentified prices from invalid stored
OHLC and retain unknown total value rather than a reported zero or full return.

The new short winner and one loser both had preceding five-session gains above
40%; the retained low-Ret5 name lost. All three shared the same missing financial
and news quality flags. Those single variables cannot identify the winning
trade. Original trigger direction, entry price, payoff distances and holding
rules matter; a contrast from a common synthetic pullback cannot be transferred
to a different breakout plan as a profitable veto.

Accordingly these two technical cutoffs are **not activated**. The implemented
change corrects the learning target, role scope and report accounting. It keeps
the configured confidence floor and current execution economics. A future
profit-selector experiment must use role-matched entry-to-exit net outcomes and
its complete predeclared trade/cash rules; the corrected feedback alone is not a
measured profit improvement.

## Evaluation method

Selection must be judged by net portfolio return, coverage, missed winners,
avoided losses and concentration, not acceptance rate or win rate alone.
Keeping all securities from a source date together avoids treating correlated
stocks as independent dates. Model/rule selection belongs inside chronological
training; old inspected dates do not become unseen after resplitting. These
design choices follow the original work on
[selection bias](https://jmlr.org/papers/volume11/cawley10a/cawley10a.pdf) and
[backtest overfitting](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf).
Date-block uncertainty and execution-cost stresses are research diagnostics,
not profitability guarantees; see the author's
[clustered-inference discussion](https://www.kellogg.northwestern.edu/faculty/petersen/htm/papers/se/se_programming.htm)
and the original [transaction-cost model](https://arxiv.org/pdf/1203.5957).

Private source plans, observation registrations, bar caches, preregistrations,
replay programs and complete result tables remain outside Git. No provider call,
daily-agent rerun, production database write, active model publication or order
is part of this investigation.
