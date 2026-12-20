# KOSPI 200 turning points

Run the research CLI from `apps/api` with a dated local input and a new private
output directory. It has no runtime registration, order path, database or
network calls. Keep the input, ranks and forecasts outside Git.

```sh
umask 077
python -m app.krx_archive.turning_points "$ROOT/panel.csv" "$ROOT/trial"
python -m app.krx_archive.turning_points "$ROOT/price_breadth.csv" "$ROOT/paired" --parallel-only
```

## Evidence

Use one row per archived KRX session from 2010-01-04 through a close in 2023 or
later. Use the information available as of each domestic close and decimal
fractions for returns. Never backfill revised data into earlier rows. The
caller must enforce publication cutoffs and validate corporate actions.

Both modes require ISO local `date`, KOSPI 200 close `ic` to two decimals, and
`k_thrust5`, the five-session change in the fraction of KOSPI names above
their 20-session mean. The full study also uses the following series.

- `k_adv5` and `k_above60` are fractions with a positive five-session return
  and above the 60-session mean. `k_nhnl60` is the share breaking a prior
  60-session high less the share breaking a low.
- `k_flow5` and `k_disp5` are five-session averages of signed turnover share
  and cross-sectional daily return dispersion. `k_size20` is the difference
  in median 20-session returns between the smallest and largest thirds by
  capitalization at the start of that period. The divergence feature
  subtracts this spread from the index return.
- `q_minus_k20` is the KOSDAQ minus KOSPI difference in advancing fractions
  over 20 sessions. Use contemporaneous membership and comparable prices.
- `top2_weight` is the capitalization share of the two largest KOSPI names.
  `top2_gap20` compares the compounded returns of the two leaders and the
  remaining names over 20 sessions, ranking by prior capitalization daily.
- `vix` is the last available level. `usdkrw_r20` and `us2y_d20` represent
  the USD/KRW return and US two-year yield change over 20 sessions.
- The full scan reports missing input counts. It rejects over 20% missing
  per feature during fitting and substitutes the training mean for sparse
  gaps. The paired model requires complete non-degenerate data after warmup.

## Timing and interpretation

While tracking a high, a close at least 5% below it confirms the last high.
The reverse uses a 5% rally from a low. Ties use the latest date. A pivot
is an ex-post label. The active leg changes only at confirmation. An alert
scores a hit when the relevant pivot is 1–5 sessions ahead and confirmed
within 20 sessions of the alert. A same-day signal gets no advance credit.
Exclude the final 20 signals from evaluation. Score unique events and
alert precision separately.

- `predictions.csv` evaluates the open leg only. Side +1 watches for a peak,
  -1 for a trough. An intervening confirmation ends that opportunity.
  For each side, fit ridge linear probabilities on every 1–7 input subset
  of 20 features. Compare the 24 lowest prior validation Brier losses
  overall and separately for 1–3 and 4–7 inputs. The simple control uses
  standardized distance to the extreme, 20-day volatility and log leg age.
  `ranks.csv` records the choices, sample counts and errors by refit year.
- `parallel.csv` fits two independent logistic regressions on every session.
  They use 20-day log volatility, the log short/medium volatility ratio,
  normalized one- and five-day returns, price position within its 20-day
  range and breadth change. The two scores can both be high. Compare
  single-direction signals, opposite pivots and simultaneous events before
  interpreting detection as directional skill.

Annual expanding fits begin in 2016. Include a label only if its full
20-session outcome window precedes the refit. Prior December validation
predictions stay pending until they mature. Only features are clipped at
three training standard deviations. The main scan starts reporting in 2018.
The independent scores start in 2023. Freeze both models before the first
2023 close, including the 85th-percentile validation thresholds. Allow
one alert per direction per five sessions. The two clocks start at their
respective series origins and continue across year boundaries.

Use these scores for offline diagnostics. Evaluation of extreme dates and
the payoff from next-open transactions are separate questions. There is
no live allocation policy here.

For additional turnover, path and ETF inputs, see the [reversal study](KRX_REVERSAL_STUDY.md).
