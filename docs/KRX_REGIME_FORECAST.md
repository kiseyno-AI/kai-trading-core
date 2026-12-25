# Offline KOSPI 200 forecasts

Run the model in a separate research directory from `apps/api`. It only reads
a local CSV and creates a new directory. It has no scheduler, broker, agent,
database or execution hooks. Keep histories and predictions outside Git.

```sh
umask 077
python -m app.krx_archive.regime_forecast "$ROOT/index.csv" "$ROOT/prices" --index-only
python -m app.krx_archive.regime_forecast "$ROOT/indicators.csv" "$ROOT/full"
python -m app.krx_archive.regime_forecast "$ROOT/paired.csv" "$ROOT/paired-run" --pair
```

## Inputs

All modes require `date` (ISO local session), `io` and `ic` (positive KOSPI 200
open and close). Include exactly one row for every archived XKRX session from
2010-01-04 through the last complete session, reaching at least 2018. Never
forward-fill market prices. The archive calendar has a bounded date range.
The model treats each row as information known by that close. Verify release
timestamps and corporate actions upstream before building the panel.

The index-only mode derives fifteen features from prices. The full model adds
the following external inputs. Use decimal returns, daily historical membership
and an unchanged convention for equal weights and missing observations.

- KOSPI breadth includes shares advancing over 1, 5 and 20 sessions
  (`k_adv1`, `k_adv5`, `k_adv20`), fractions above moving averages
  (`k_above20`, `k_above60`), net share making 60-session highs less lows
  (`k_nhnl60`), and the five-session change in `k_above20` (`k_thrust5`).
- `k_flow1` is signed turnover divided by turnover, `k_flow5` its five-session
  mean and `k_disp5` the five-session mean cross-sectional return dispersion.
  `k_size5` and `k_size20` compare median returns of bottom and top prior
  capitalization thirds. Include KOSDAQ minus KOSPI 20-day advancer fractions
  (`q_minus_k20`) and KOSDAQ breadth above its 20-day averages (`q_above20`).
- Use the last available VIX level (`vix`), returns (`usdkrw_r5`, `usdkrw_r20`,
  `usdkrw_r60`, `vix_r5`, `vix_r20`, `wti_r20`), US 10y less 2y yield
  (`us_curve`), 20-session differences in percentage points (`us2y_d20`,
  `us10y_d20`, `us_curve_d20`, `fedfunds_d20`), US CPI growth (`cpi_yoy`)
  and unemployment (`unemployment`). Lag releases to the Korean close.
- The optional pair diagnostic additionally requires aligned positive
  `stock_open`, `stock_close`, `bond_open`, `bond_close` on consistent
  adjustment bases, and complete as-of VIX. Its exploratory single feature
  was chosen after studying historical results. Keep it separate in evaluation.

Training rejects features below 80% coverage and missing whole external
rows from 2015. Other isolated gaps are imputed at the training mean.
Inspect `missing_inputs` before using the outputs for research.

## Interpretation

`signals.csv` records forecasts from 2018. A signal from close T enters at
T+1 open. For each horizon (5, 20, 60), `up` estimates a positive return at
expiry. `risk` and `rally` measure any close reaching a loss or gain of
3%, 5% or 10% respectively from entry. Both barriers may be hit. The
`base_`, `vol20_` and `ma200_` columns are prior frequencies and single-input
controls. These clipped linear estimates are uncalibrated.

Each January the model fits every subset of one to three predictors on
expanding data with all outcomes complete before the year. Scale and clip
inputs using only training statistics. The ridge penalty is 0.15 times
the training count. Average the best twelve subsets for each event using
Brier loss on previously generated, matured annual forecasts since 2015.
`selections.csv` records those combinations, their loss and effective row
counts. Forward windows overlap. Use disjoint windows, block resampling
and untouched future observations when testing a proposed use.

A second model uses trailing 5, 20 and 60-session log RMS volatility to
estimate the next 20-session annualized RMS (`forecast_vol20`, decimal).
The first return starts at the next open. Scale historical log paths by
the ratio of current and fitted volatility to estimate the chance of
exceeding 20% annualized RMS (`high_vol20`) and crossing either 5% price
barrier (`path_risk20`, `path_rally20`). This estimates the size of movements.
It does not determine direction.

With `--pair`, `stock_win20` estimates the probability of a higher 20-day
gross ETF return than the bond ETF, alongside the historical frequency
`base_stock_win20` and prior-years empirical `vix_rank`. Separate trading
simulations must account for costs, slippage, tracking, and liquidity.
None of these outputs authorize trades.
