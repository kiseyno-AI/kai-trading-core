# Experimental cost-aware outcome selection

This module estimates a candidate's return and downside from stored, dated
features. It is separate from an LLM's confidence score and from order authority.
An implemented predictor is not evidence that it can select profitable trades.
Only a compatible, explicitly supported chronological-validation artifact can
enter a new decider request. Unsupported research results remain outside dispatch.

## Shared calculation

`app.analytics.expected_net_edge_features.build_feature_row` is the common
training and serving producer. Its fixed `ohlcv16_v1` features describe past
returns, source-session gap/range, volatility/ATR, relative volume, moving-average
distance and contemporaneous market state. It excludes future bars and validates
prices, dates and volumes. Turnover is consistently a **close-times-volume
proxy**, not a claim that raw exchange trading value was available.

The stored-data adapter admits exact approved daily-bar sources, not plausible
OHLC copied from a carry-forward or valuation snapshot. Market features need at
least 500 valid constituents and exact prior exchange sessions. Current active
status is not a historical-universe filter. The serving adapter compares the
source close with the request's canonical close and uses bounded date caches;
missing evidence leaves this optional context unavailable.

`fit_outcome_model` implements three small, fixed research families:

- Ridge gross-return and downside regressions, with standardized training-only
  inputs, date-balanced weights, unit regularization and unpenalized intercept.
- Regularized logistic probability of a positive return under an explicit 80bp
  scenario, combined with historical positive/nonpositive payoff estimates.
- Eight market/trend/volatility states, shrunk toward the training-wide mean
  using ten source-date equivalents of prior mass.

Training uses only outcomes whose end date is **strictly before** the training
cutoff. It requires at least 40 distinct source dates by default. Duplicate
symbol/date examples cannot inflate support. The training target is clipped to
±20%; this is a robust regression estimate, not an unbiased estimate of all
tail outcomes. Validation must retain the original, unclipped outcomes.

For gross return `g` in percentage points and a round-trip allowance `b` in
basis points, each price leg carries half the allowance:

```text
scenario_net_return_pct = g - (b / 200) * (2 + g / 100)
```

For example, a 2% gross forecast becomes 1.495% at 50bp and 1.192% at 80bp.
Those are hypothetical cost scenarios, not measured execution costs. The loss
head plus an allowance is a downside proxy, not a calibrated risk quantile,
confidence bound or position-sizing permission. Ridge and state models report
no success probability. Logistic probabilities explicitly identify their
cost target and remain labelled uncalibrated model estimates.

The pure research interface also supports a separately declared ATR pullback
protocol with a price-touch model. It multiplies conditional return by estimated
eligible price-touch probability; an unfilled order has zero trade return.
Price-through in a daily bar is not proof of an actual broker fill. This protocol
is **not** admitted by the initial serving artifact scope.

## Serving and isolation

`app.analytics.expected_net_edge_context` publishes and reads an atomic
`expected-net-edge/active` artifact using `SideAgentStore`. It checks schema,
content hash, size, finite values, timestamps, role and horizon before loading
market data. Initial serving covers next-session-open to fixed-horizon-close
models: short-term one session, signal three sessions. It does not infer another
holding horizon or reproduce target/stop execution P&L.

Artifacts are bounded to 128KiB and the per-candidate context to 4KiB. A future,
expired, corrupt, unsupported or missing artifact yields no new context and no
feature query. The current serving scenario is restricted to the existing 50bp
configured non-spread allowance; another configured cost leaves the optional
context unavailable. Advice explicitly labels research 50/80bp assumptions and
unmeasured live spread/slippage. No failure becomes a daily-pipeline prerequisite.

The shared orchestrator adds eligible evidence to
`signal_decider_policy.expected_net_edge` before normal and durable input
fingerprints. Full and compressed requests preserve it. Post-response
revalidation retains the exact dispatched prediction; it never reloads a new
model or recalculates a prediction. Legacy requests without this optional input
remain unchanged. Scheduled and explicit/recovery decider paths use the same
builder. There is no model fit or extra agent feedback on a price touch.

No confidence score, price, quantity, order handler or execution gate is changed.
The returned `select`, `avoid` or `insufficient_evidence` is advisory only. An
unsupported model cannot create a buy candidate merely by producing a positive
number. No automatic training schedule or model promotion is added here.

## Evaluation protocol

Research must freeze features, entry/exit semantics, costs and selection rules
before reading its evaluation period. Split by source date and purge unresolved
label intervals; do not randomly split correlated stock rows. Compare with cash
and matched constrained baselines. Preserve unfilled reservations, unknown
selected paths, daily capacity, duplicate-symbol exclusion and realistic cash
release. Report loss avoided together with winners missed.

Next-open endpoint forecasts, conditional limit-entry returns, and conservative
target/stop plans are different experiments. Barrier ordering inside a daily
bar can be unknown; pessimistic ordering and gap execution assumptions must be
specified rather than awarding an early target. A result from a reused test
period is exploratory, even if the implementation has no direct lookahead.

Current stored bars can contain later repairs or price adjustments. Synthetic
bar exclusion and discontinuity checks do not establish a complete historical
as-available feed. Missing raw turnover is not zero liquidity. Neither an old
model alias nor current symbol activity proves historical eligibility.

The experiments accompanying this implementation did not establish a model
eligible for promotion. No production model artifact is installed. Quantitative
outcomes, source datasets and experiment scripts stay private outside Git.

## Public test seams

- The common feature producer: worked values, future invariance, data guards.
- Numeric fit/predict/evaluate: mature outcomes, date weights, costs, missing
  probability calibration and neutral invalid inputs.
- Publish/read/dispatch: artifact time/hash/size/cost scope, both roles,
  transport, fingerprints, frozen evidence and legacy compatibility.

Method references: [ridge regularization](https://homepages.math.uic.edu/~lreyzin/papers/ridge.pdf),
[proper probability and quantile scoring](https://sites.stat.washington.edu/raftery/Research/PDF/Gneiting2007jasa.pdf),
[distribution-drift limitations](https://arxiv.org/abs/2202.13415), and
[daily replay versus actual fills](https://hftbacktest.readthedocs.io/en/latest/order_fill.html).
These support the evaluation mechanics, not this system's profitability.
