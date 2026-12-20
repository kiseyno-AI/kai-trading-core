# Detecting established trends and testing equity targets

This is an offline extension of [the reversal study](KRX_REVERSAL_STUDY.md).
It does not write to any account, job, database or broker. From `apps/api`,
use the private panel after validating the observation dates of all inputs.

```python
from pathlib import Path
import pandas as pd
from app.krx_archive import trend_rotation

p = pd.read_csv(Path("panel.csv"), parse_dates=["date"])
events = trend_rotation.detect(p, with_breadth=True)
probabilities = trend_rotation.continuation(p)
stock_weights = trend_rotation.targets(p)
```

Add adjusted open and close of the defensive ETF in `bond_open` and
`bond_close`. For `large_above20`, `mid_above20` and `small_above20` use the
share above the 20-session mean in each KOSPI capitalization tercile.
Use capitalization ranks observed 20 sessions ago. A current industry or
index membership list would introduce hindsight.

## Interpretation

- The event labels identify dates 1–10 sessions after a trailing and
  forward 20-session extreme. Use the last occurrence of tied prices. A
  rally or fall must extend at least 10% at session 42 or 63 with two
  thirds of closes on the expected side. Use these labels only in historical
  fits and evaluation. At a live edge the label is unknown.
- Price state requires the five-session return and distance from the
  20-session mean to agree. Confirmed state additionally requires the same
  direction in at least two terciles. States are -1, 0 and +1. Count a
  transition into a state separately from the number of days in that state.
- Continuation scores use the next open as the basis. In addition to the
  original single-ETF outcomes, win is the probability that the equity
  ETF outperforms the defensive ETF over the indicated horizon before costs.
  The internal model adds changes in market participation, new-high minus
  new-low breadth and the lowest tercile participation rate to four price
  variables. The original and trend models match the previous feature sets.
- All fits purge incomplete horizons. The first 200 sessions are for warmup.
  Validation years 2016–22 use annual expanding fits. All later forecasts
  use one fit frozen at the end of 2022. For either class below five
  observations use the historical proportion with one prior per class.

## Paper weights

Targets contain eight families, two exposure ranges and four risk variants.
The stock fraction is 90/60/20% or 100/60/0% for bullish, neutral and
bearish signals respectively. Compare the two states above, distance from
the 200-session average, four mean 42/63 leadership predictions (upper and
lower cutoffs 55% and 45%), and a 50/50 mix of confirmed and internal weights.

The guard reduces exposure to the defensive level at an 8% decline from the
rolling 20-session high. Release requires price state +1 and the drawdown
trigger to be clear. The volatility cap divides 15% by annualized trailing
20-session log volatility. The combined variant applies the cap last.

These are close-time research targets. In any replay defer fills until at
least the next session and charge costs on both legs and liquidation.
Choose rules only with completed validation periods. Never use the best
test-period return as an estimate for future performance.

See [defensive limits and partial re-entry](KRX_TREND_REENTRY.md) for a
schedule-aware test of recoveries after a defensive allocation.
