# Comparing stock forecasts with the same observed inputs

This research CLI reads sealed inputs only. It does not change the daily
pipeline, execution, or agent evidence. Use an existing private directory
outside the checkout. Run from `apps/api`:

```sh
umask 077
python -m app.krx_archive.evidence_replay --start 2026-05-08 --horizon 1 \
  --replay "$REPLAY" --flow "$FLOW" --earnings "$EARNINGS" \
  --raw "$PRICES" --slippage-bps 15 > "$PRIVATE/new-result.json"
```

Add `--compare-costs` to keep the original results and report a second
cash-aware comparison. A forecast must strictly exceed `1 / round_trip_multiplier - 1`.
Unused slots remain cash. The denominator stays at 15 even when a stock
cannot be bought. The liquidity control matches the combined model's
proposed slot count before checking opens, with independent fills.
An all-cash period has zero return and zero entries. No evaluation periods
produce an empty comparison and an insufficient-history status. Changing
slippage changes both the selection threshold and simulated fees.

Use fresh output paths. The [sealed replay](KRX_MODEL_REPLAY.md) must also
include KOSPI or KOSDAQ in the universe CSV market column for each stock.
The flow and earnings directories contain closed `flow.sqlite3` and
`filings.sqlite3`. With `--raw`, use only the separate unadjusted
[prices archive](KRX_HISTORICAL_PRICES.md) for prices, with the original
calendar and stock list. A missing board invalidates that session. The
last observed session truncates the sample. Without that option use the
original replay with its existing quarantine. Do not fill one source from
another. Confirm close definitions, adjustments and corporate actions
separately. Input digests in each result identify the observations used.

## What is measured

1. Select every first or fifth session from the given start, with at least
   60 prior sessions. Use the existing liquidity and price history checks.
   Require same-market PyKRX foreign and institutional net shares and
   short volume for that exact day. Divide all three by total share volume.
   Missing, duplicate and delayed values are excluded. Apply separate KST
   floors for [investor flows](https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd?screenId=MDCSTAT023)
   at 20:00 and [short sales](https://data.krx.co.kr/contents/MDC/STAT/srt/MDCSTAT301.jsp)
   at 20:10 on the signal date. These scheduled publication times cannot
   certify individual rows. Earlier captures and invalid clocks are excluded,
   including historical observations with uncertain timestamps. Foreign
   investors and other foreigners are separate categories. Capture must
   precede midnight at the start of the entry date and the stored availability
   date must be no later than entry.
2. Use [known consolidated operating income](KRX_EARNINGS.md) in KRW for
   the latest comparable period ending within 200 days. Scale the year-on-year
   amount change by the sum of absolute current and prior values. Exclude a
   zero denominator. No paid estimates, later revisions, retrospectively
   downloaded industry reports or intraday timing guesses enter the forecasts.
3. Keep the identical complete cases for all four rankings, including the
   liquidity benchmark. Fit separate ridge forecasts on all earlier completed
   periods with at least 15 resolved observations. Require 24 periods for
   one-session holdings or eight for five. Compare the original six price
   features, then the three extra volume ratios, then the income feature.
   The target is the next open to the first or fifth close. Training labels
   must mature by the next signal. A model with too little history abstains.
4. Keep 15 equal paper slots with the [same two-sided cost and missing-exit
   assumptions](KRX_MODEL_REPLAY.md). Unfilled entries remain cash. A missing
   exit after entry is stressed as a full loss and also reported at zero
   return. Prices are hypothetical. Share lots, fills, auction access and
   dividends are unverified. A 95% paired three-period block interval relative
   to the price model is reported only with at least 24 evaluation periods.
   Skipped dates are not annualized. Sparse coverage, correlated periods,
   selection of surviving stocks and incomplete issuer histories limit the
   interpretation. Test different starting offsets separately. They overlap
   and must not be pooled as independent observations.
