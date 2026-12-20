# Reversal timing and medium ETF trends

Run this command from `apps/api` on private research data. Use a new directory
for each replay. No services, orders, external calls or scheduled jobs are
involved.

```sh
umask 077
python -m app.krx_archive.reversal_study "$ROOT/augmented.csv" "$ROOT/results"
```

The input must cover consecutive KRX sessions from 2010-01-04 to a closed
session in 2023 or later. The cutoff is fixed at the end of 2022. Respect
when each input was first observable. Use decimal fractions, positive prices
and ISO dates. Keep all inputs, model outputs and symbols outside Git.

## Input

Use [the turning point conventions](KRX_TURNING_POINTS.md) for `date`, `ic`,
`k_thrust5`, `k_nhnl60`, `top2_weight` and `usdkrw_r20`. Provide KOSPI 200
open `io`, adjusted KODEX 200 ETF prices `stock_open` and `stock_close`,
plus the following close-time breadth measures.

- `k_above20` is the share above the trailing 20-session average.
- Turnover is traded value divided by capitalization. `k_turn_breadth20`
  is the share above each stock's prior 20-session turnover mean.
- `k_turn_rel20` is aggregate turnover divided by its prior 20-session
  average, minus one.
- `k_top10_shift20` is the top ten traded-value share minus its previous
  20-session average. Rank by traded value on each day.
- `k_hot_nh60` is the share with both above-average turnover and a close
  above the highest close of the previous 60 sessions.

## Outputs

- `forecasts.csv` compares the previous independent pair, an extension
  using phase, distance and age, and an expanded turnover and breadth
  model. A second pair of expanded models splits on the 75th percentile
  of top-two concentration in training. Sparse classes with fewer than
  five observations of either outcome use the pooled score. Report
  fallback and concentration above the training maximum separately.
  The blend gives equal weight to the pooled and group predictions.
  Scores for each side can both be high. Score the first five future
  sessions, requiring a 5% confirmation by session 20. Maintain five
  sessions between alerts on the same side across calendar boundaries.
- `paths.csv` estimates separate cumulative probabilities for days 1–10
  of a 5% pivot confirmed by day 30. Sort the daily estimates to ensure
  monotonicity. Conditional timing divides by the day-10 probability.
  An unconditional median may lie beyond the horizon. Additional decline
  is a positive loss from next open to the lowest close over five or ten
  sessions, or through the first qualified trough capped at ten sessions.
  The q50 and q90 columns use either empirical training quantiles, volatility
  rescaling, or quantiles from 150 nearest training days rescaled by current
  volatility. Measure losses at closing prices. No intraday minimum is implied.
- `etf.csv` uses ETF prices for the target and price indicators. Up means
  a close above the next open at 42 or 63 sessions. Bull and bear require
  +10% and −10% respectively. Sustained events additionally require two
  thirds of the closes on the corresponding side of entry. The separate
  pivot forecasts use 5%, 10% and 15% reversals with respective lead windows
  of 5, 10 and 10 sessions and confirmation windows of 20, 63 and 63 sessions.
  In early validation folds with fewer than five examples of either class,
  use the historical rate with one pseudo-observation per class. The trend
  model uses price, turnover, breadth and USD/KRW. Domestic omits FX.

Only labels that have completed the entire forward window can enter each fit.
Validation starts in 2016 with annual expanding fits. For alert thresholds use
the 85th percentile of prior out-of-fold scores. Fit the path distributions
once at the cutoff. Use non-overlapping start schedules for horizon checks and
keep unobserved endings out of the score. Dates from one move share outcomes.
No probabilities from different horizons are mutually exclusive.

See [trend detection and paper equity targets](KRX_TREND_ROTATION.md) for the post-turn study.
