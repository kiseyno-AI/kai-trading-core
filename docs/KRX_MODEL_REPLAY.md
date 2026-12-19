# KRX research model replay

Run from `apps/api` with a trusted, sealed replay and private output outside
the checkout. No database, model service, agent, network or trading integrations
are used. The archive must contain `SHA256.inputs`, `universe.csv`,
`raw-local.npz`, `sector.csv` and `sector.npz`. See the
[archive format](KRX_RESEARCH_ARCHIVE.md). Each sector column follows the
symbol order in its CSV. Its date-major arrays are open, close, validity and
daily turnover proxy under keys `o`, `mark`, `ok` and `dv`, with session dates
in `d`. Two broad-market ETFs are excluded from sector selection.

```sh
umask 077
python -m app.krx_archive.replay_models --replay "$REPLAY" --start 2018-01-01 \
  --slippage-bps 15 --latest-risk > "$PRIVATE/replay.json"
```

Use new output paths for cost sensitivities at 35 and 65 basis points. The
optional `latest_risk` object contains only eligible stocks at the latest
verified session, with training counts and last matured label. Its 20-session
scores are uncalibrated. A missing score means no evidence. There is no route
from this file to a decider, a plan or an order.

## Training and comparison

* Validate the file digests and XKRX session axes. Exclude disputed 2026-07-23
  observations while preserving the calendar. Ignore active status. Use the
  frozen sample's stock classification and explicitly observed sector ETF
  histories. Historical delistings, corporate actions and prices as originally
  published are incomplete. Sample selection and adjustment bias remain.
* Start after 60 sessions and evaluate every 21 sessions. Require 61 consecutive
  valid marks, no absolute daily move over 30.5%, price at least KRW 1,000 and
  median 20-session turnover proxy of at least KRW 2 billion for stocks and
  500 million for sector ETFs. Stock turnover uses close times volume.
* At each signal close, fit separate ridge targets on the last 36 completed
  training periods, requiring 24. Standardize using training rows only, with
  penalty 0.1 on mean squared error and an unpenalized intercept. Inputs are
  5-, 20- and 60-session returns, daily volatility, distance below the trailing
  high and log liquidity. The market model uses cross-sectional medians plus
  positive 20-session breadth to predict a positive equal-weight return.
  Sector ETFs predict excess over the eligible ETF mean. Stock targets are
  1-, 5- and 20-session open returns, any closing decline of at least 10%
  from entry and worst nonpositive closing return. Clip binary scores to
  [0, 1]. Training and prediction diagnostics use complete outcomes only.
  Missing labels can bias these diagnostics. Earlier test periods can enter
  later fits only after their scheduled exit.
* Buy at the following open and sell at the open 20 sessions later. Only the
  entry auction and prior close determine buy eligibility. Unavailable or
  extreme entry gaps outside [−30.5%, +29.5%) leave cash. Keep selections
  fixed. An unknown path, structural jump or exit gap outside (−29.5%, +30.5%]
  counts as an unresolved holding. Stress it at full loss and show recovery
  at zero net return separately. Other slots pay the frozen research cost
  assumptions of 0.003505814% on purchase and 0.203345972% on sale, plus
  slippage in each direction. Apply the same stress to ETFs. Prices at the
  auction cannot prove fills. The replay assumes fractional equal allocations
  and omits cash interest, capacity, dividends and order-level execution.
* Allocate 75% to 15 stocks ranked by predicted 20-session return minus
  0.1 times downside score and 25% to three sector ETFs by predicted excess.
  Halve exposure below a 0.5 market score. Compare with the most liquid
  baskets at full and equal exposure on exactly the same eligible periods.
  Exclude periods outside sealed ETF coverage or lacking enough prior sector
  samples. The separate retrospective `exploratory` comparison ranks 15 stocks
  by lowest downside score alone against 15 liquid stocks on those periods.
* All returns and drawdowns are fractions. Drawdown uses period endpoints only.
  Paired differences use the mean return difference per matched period. The
  95% descriptive interval uses 5,000 circular resamples of three consecutive
  matched observations with seed 1220, withheld below 24 pairs. It cannot
  account for missing historical securities, omitted calendar gaps, or
  post-hoc strategy selection. Diagnostics average period scores, comparing
  Brier loss against trailing rates and absolute return errors against zero.
  Lower scores are better. No result authorizes a trading change.

The input manifest may include historical test instruments. Count and exclude
noncanonical stock codes before selection. Each prediction uses only the signal
window. Outcome verification also requires evidence that the scheduled exit bar
is valid. A session with no valid marks anywhere in either market panel leaves
the basket and loss stress in the period audit, marks `market_data_gap`, and
keeps that pair out of the compounded comparison. The separate
`unscorable_periods` count reports such paired exclusions. Individual stock
gaps still use the unresolved-position stress.
