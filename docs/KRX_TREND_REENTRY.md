# Defensive limits and partial re-entry

This offline extension of [trend rotation](KRX_TREND_ROTATION.md) returns
close-time targets. It never places orders or changes the daily pipeline.

Start with a consecutive private KRX panel indexed by trading date. Align
the frozen `continuation` forecasts by date. Do not carry missing observations
forward. Use at least 200 sessions of history, then restrict the evaluation
to dates with complete estimates and the chosen schedule.

1. `budget(frame)` returns the trailing 20-session volatility budget and a
   second budget raised from 15% to 18% annualized risk when the price and
   two size groups confirm a rally and mean `price_sustained_bull42` and
   `price_sustained_bull63` is at least 25%. Both fractions are capped at one.
2. `defensive_cap(frame)` subtracts 25 percentage points of available
   equity for each of four conditions. The close is below the 200-session
   average, price state is negative, two of three size groups have fewer
   than half above the 20-session average, or the close is at least 8%
   below its 20-session high. Use the minimum of budget and cap.
3. `rebound(frame)` requires a positive daily ETF return, at least 55% of
   prior losers advancing and at least 55% of traded value in advancing
   stocks. For `loser_adv`, form the cohort of stocks with a negative
   trailing 20-session return as of the previous close. Restrict to rows
   comparable today and store that count as `loser_n`. At least ten are
   needed. For `up_value` use the sum of today's traded value of advancing
   stocks divided by total eligible value including unchanged names. Both
   inputs are fractions. Unavailable recovery observations do not trigger.

```python
from app.krx_archive import trend_reentry as study

budget = study.budget(frame).boost
cap = study.defensive_cap(frame)
signal = study.rebound(frame)
valid = cap.notna() & budget.notna()
target = budget.clip(upper=cap)[valid]
# scheduled is a boolean Series aligned to the evaluation dates.
plan = study.reentry_plan(target, cap[valid] <= .25, signal[valid], scheduled)
reviews = scheduled | plan.extra
weights = plan.equity.clip(upper=budget[valid])
```

Run a separate plan per schedule. A defensive review must first set a
target below the partial fraction. The first qualifying recovery during
that spell requests one partial step. The existing target applies at the
next scheduled review. The flag resets when defense clears. A review is
not a fill. Backtests must handle the trade threshold, funding, costs,
liquidity and liquidation independently. Use the next session or later.

Never use the duration of a completed bond holding as a signal. Evaluate
all exits and fixed forward windows, including prolonged declines. Treat
overlapping holding periods from shifted schedules as dependent observations.

See [session timing and persistent downside](KRX_SESSION_EDGE.md) for offline follow-up measurements.
