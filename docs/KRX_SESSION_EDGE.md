# Closing, overnight and persistent downside research

These are offline measurements for [partial re-entry](KRX_TREND_REENTRY.md).
They never request credentials, fetch observations, write to a production
database, send orders, or change a running allocation. Keep the private
datasets and portfolio replays outside the repository.

## Input clocks

- Pass `session_edge.late_recovery` a frame of completed windows ending at
  15:10 Seoul time. Supply `r30` as a decimal return, `v30` and `vprev30`
  in shares for two consecutive 30-minute windows, and `full60` as 1
  only for a complete regular session window. The indicator requires a
  rising price and larger volume. Exclude later observations from the input,
  align minute start versus end labels, and price any simulated fill later.
  Total volume cannot identify which group of investors bought shares.
- `before_open` takes consecutive local KRX dates and a numeric series
  indexed by timezone-aware availability times. It selects the latest new
  observation after the preceding 15:30 KST cutoff through 08:30 inclusive.
  A missing reading stays missing. Exclude special hours that violate the
  regular close assumption. Use a distinct source series for each feed.
  Never substitute a regular futures close for an overnight observation.
  An overseas proxy has its own clock, currency and tracking differences.

## Risk forecasts

Pass a complete consecutive panel from 2010 using the date and index close
columns from [trend rotation](KRX_TREND_ROTATION.md), aligned stock and
bond ETF opens, the stock ETF close, fractions above the 20- and 60-session
averages, and the signed 60-session net high fraction. Use information
available after the local close. The first possible fill is the next open.

`persistent_decline` starts at the next open. It identifies relative
stock underperformance of at least 5% after 42 subsequent sessions, with
at least 28 of those 42 relative prices below entry. The last 43 outcomes
are unknown. `decline_risk` compares a price model (5- and 60-session
returns and 20-session volatility) with that model plus market breadth.
The same rolling yearly estimation and frozen 2023 cutoff as trend rotation
are used. Remove all 43 immature rows at each training boundary. The base
rate is the observed training frequency. When evaluating a separate period,
also remove outcomes crossing its end.

Inspect probability calibration, the number of warnings and the results
on pullbacks. Overlapping target windows are dependent. An inactive alarm
can produce identical returns to the control without validating the model.
The functions do not select a threshold or authorize a portfolio change.
